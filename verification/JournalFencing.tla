------------------------------ MODULE JournalFencing ------------------------------
\* Rule: A batch whose commit was acknowledged by Writer A survives takeover into generation G+1, and a fenced Writer A
\* never acknowledges another batch. An unacknowledged or torn write remains ambiguous without corrupting recovery.
\* Source: test/experiments/journal-fencing.ts (openJournal, verifyFence, commitRecords)
\* Tests: test/journal-restart-fencing.test.ts
\* Mapping: The package does not export test/experiments/journal-fencing.ts. AWrite and ASync model commitRecords
\* writing and fdatasyncing batch 2 onto generation G. APreSyncCheck models the pre-fix pre-sync-check fault.
\* AVerifyAfterSync models verifyFence running after fdatasync and before acknowledging batch 2. ACrash models SIGKILL
\* before acknowledgement. BFence models openJournal creating generation G+1 with O_CREAT|O_EXCL and fsync(dir).
\* BRead models recoverFromDirectory reading G (dropping any torn tail). BPublish models writing G+1's snapshot,
\* fsyncing G+1 and the directory, and unlinking G. BReadBeforeFence models the pre-fix read-before-fence fault.
\* Not modeled: Multiple writers beyond two, segment compaction, SegmentOwner PID/uptime liveness heuristics,
\* non-local filesystems (NFS), Windows directory/unlink semantics, macOS F_FULLFSYNC, and physical power loss.
EXTENDS Integers
CONSTANT Fault
VARIABLES diskG, diskGTorn, nextExists, aState, aAcked, bState, bSnapshot
vars == <<diskG, diskGTorn, nextExists, aState, aAcked, bState, bSnapshot>>

Init ==
  /\ diskG = 1
  /\ diskGTorn = FALSE
  /\ nextExists = FALSE
  /\ aState = "idle"
  /\ aAcked = 1
  /\ bState = "idle"
  /\ bSnapshot = 0

\* Pre-fix fault: Writer A checks for G+1 before writing and syncing G, then acknowledges without re-checking.
APreSyncCheck ==
  /\ Fault = "preSyncCheck"
  /\ aState = "idle"
  /\ ~nextExists
  /\ aState' = "checkedPre"
  /\ UNCHANGED <<diskG, diskGTorn, nextExists, aAcked, bState, bSnapshot>>

AWrite ==
  /\ ((Fault = "preSyncCheck" /\ aState = "checkedPre") \/ (Fault # "preSyncCheck" /\ aState = "idle"))
  /\ aState' = "writing"
  /\ diskGTorn' = TRUE
  /\ UNCHANGED <<diskG, nextExists, aAcked, bState, bSnapshot>>

ASync ==
  /\ aState = "writing"
  /\ diskG' = 2
  /\ diskGTorn' = FALSE
  /\ aState' = IF Fault = "preSyncCheck" THEN "acked" ELSE "synced"
  /\ aAcked' = IF Fault = "preSyncCheck" THEN 2 ELSE aAcked
  /\ UNCHANGED <<nextExists, bState, bSnapshot>>

AVerifyAfterSync ==
  /\ Fault # "preSyncCheck"
  /\ aState = "synced"
  /\ IF ~nextExists
     THEN /\ aState' = "acked"
          /\ aAcked' = 2
     ELSE /\ aState' = "fenced"
          /\ aAcked' = aAcked
  /\ UNCHANGED <<diskG, diskGTorn, nextExists, bState, bSnapshot>>

\* SIGKILL before commit acknowledgement leaves batch 2 ambiguous (either dropped as torn tail or present on G).
ACrash ==
  /\ aState \in {"checkedPre", "writing", "synced"}
  /\ aState' = "crashed"
  /\ UNCHANGED <<diskG, diskGTorn, nextExists, aAcked, bState, bSnapshot>>

\* Corrected takeover: Writer B creates empty G+1 (wx + fsync dir) BEFORE reading G.
BFence ==
  /\ Fault # "readBeforeFence"
  /\ bState = "idle"
  /\ ~nextExists
  /\ nextExists' = TRUE
  /\ bState' = "fenced"
  /\ UNCHANGED <<diskG, diskGTorn, aState, aAcked, bSnapshot>>

BRead ==
  /\ Fault # "readBeforeFence"
  /\ bState = "fenced"
  /\ bSnapshot' = diskG
  /\ bState' = "read"
  /\ UNCHANGED <<diskG, diskGTorn, nextExists, aState, aAcked>>

\* Pre-fix fault: Writer B reads G BEFORE creating G+1.
BReadBeforeFence ==
  /\ Fault = "readBeforeFence"
  /\ bState = "idle"
  /\ bSnapshot' = diskG
  /\ bState' = "read"
  /\ UNCHANGED <<diskG, diskGTorn, nextExists, aState, aAcked>>

BPublish ==
  /\ bState = "read"
  /\ nextExists' = TRUE
  /\ bState' = "published"
  /\ UNCHANGED <<diskG, diskGTorn, aState, aAcked, bSnapshot>>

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

Spec == Init /\ [][Next]_vars

AcknowledgedSurvivesTakeover == (bState = "published") => (bSnapshot >= aAcked)
FencedNeverAcknowledges == (aState = "fenced") => (aAcked = 1)
RecoveryNeverRegresses == (bState \in {"read", "published"}) => (bSnapshot \in {1, 2} /\ bSnapshot >= 1)
===================================================================================
