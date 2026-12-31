-------------------------- MODULE PublicationAdmission --------------------------
\* Rule: A new publication enters only within the item and byte limits. A reservation is held until its write settled,
\* also after retirement. A control packet needs no publication slot. Waiting calls have separate item and byte
\* limits. Admission takes the oldest waiter first, and retirement drops the queue.
\* Source: src/publicationAdmission.ts (PublicationAdmission, reserve, release, queue, remove, stop)
\* Source: src/portable.ts (publish, fail)
\* Source: src/qosZeroWrites.ts (QosZeroWrites, run, settle, retire)
\* Tests: test/outgoing-admission.test.ts, test/publish-wait.test.ts
\* Mapping: Reserve is reserve in publish. Complete is settle returning the byte count to release.
\* Retire is fail, where retire rejects the callers and each reservation still returns from its own write. Control
\* is a ping or a subscription change, which never calls reserve.
\* Wait adds a blocked publish. Cancel removes it on abort. Reserve covers both immediate admission and the head
\* claiming its place after a wake. The head stays queued until that claim, including while its promise is ready.
\* Not modeled: The Maximum Packet Size check, the publishSize formula, the QoS 1 queue, which QosOneOutbound
\* covers, QoS 0 writes that wait for resends, and restore, which counts the publications of a resumed session even
\* above the limits of the new connection.
EXTENDS Naturals, FiniteSets, Sequences
CONSTANT Fault
VARIABLES held, reserved, retired, controlSent, waiting, overtaken
vars == <<held, reserved, retired, controlSent, waiting, overtaken>>
Items == {1, 2, 3, 4}
Bytes(items) == (IF 1 \in items THEN 1 ELSE 0) + (IF 2 \in items THEN 1 ELSE 0)
                + (IF 3 \in items THEN 1 ELSE 0) + (IF 4 \in items THEN 4 ELSE 0)
Queued == {waiting[i] : i \in DOMAIN waiting}
Room(item) == /\ (Fault = "items" \/ Cardinality(reserved) < 2)
              /\ (Fault = "bytes" \/ Bytes(reserved \cup {item}) <= 4)
Init == /\ held = {} /\ reserved = {} /\ retired = FALSE /\ controlSent = FALSE
        /\ waiting = <<>> /\ overtaken = FALSE
Wait == \E item \in Items \ (held \cup Queued):
  /\ ~retired /\ (waiting # <<>> \/ ~Room(item))
  /\ (Fault = "waitItems" \/ Len(waiting) < 2)
  /\ (Fault = "waitBytes" \/ Bytes(Queued \cup {item}) <= 4)
  /\ waiting' = Append(waiting, item)
  /\ UNCHANGED <<held, reserved, retired, controlSent, overtaken>>
Cancel == \E item \in Queued:
  /\ waiting' = SelectSeq(waiting, LAMBDA x : x # item)
  /\ UNCHANGED <<held, reserved, retired, controlSent, overtaken>>
First(item) == IF waiting = <<>> THEN TRUE ELSE item = Head(waiting)
Reserve == \E item \in Items \ held:
  /\ ~retired /\ Room(item)
  /\ (First(item) \/ Fault = "order")
  /\ overtaken' = (~First(item))
  /\ waiting' = SelectSeq(waiting, LAMBDA x : x # item)
  /\ held' = held \cup {item} /\ reserved' = reserved \cup {item}
  /\ UNCHANGED <<retired, controlSent>>
Complete == \E item \in held:
  /\ held' = held \ {item} /\ reserved' = reserved \ {item}
  /\ UNCHANGED <<retired, controlSent, waiting, overtaken>>
Retire == /\ ~retired /\ retired' = TRUE
          /\ reserved' = IF Fault = "release" THEN {} ELSE reserved
          /\ waiting' = IF Fault = "keep" THEN waiting ELSE <<>>
          /\ UNCHANGED <<held, controlSent, overtaken>>
Control == /\ ~retired /\ ~controlSent
           /\ (Fault # "control" \/ Cardinality(reserved) < 2)
           /\ controlSent' = TRUE /\ UNCHANGED <<held, reserved, retired, waiting, overtaken>>
Next == Wait \/ Cancel \/ Reserve \/ Complete \/ Retire \/ Control
Spec == Init /\ [][Next]_vars
BoundedWaiters == Len(waiting) <= 2
BoundedWaitingBytes == Bytes(Queued) <= 4
OldestFirst == ~overtaken
RetiredQueueEmpty == retired => waiting = <<>>
WaitersHoldNothing == Queued \cap reserved = {}
BoundedItems == Cardinality(reserved) <= 2
BoundedBytes == Bytes(reserved) <= 4
PendingCovered == held \subseteq reserved
ControlAvailable == (~retired /\ ~controlSent) => ENABLED Control
=============================================================================
