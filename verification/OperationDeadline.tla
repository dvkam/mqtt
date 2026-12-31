------------------------- MODULE OperationDeadline --------------------------
\* Rule: One timer covers every pending operation. Each operation keeps its own deadline. The session retires at the
\* first deadline that governs its operation. Once disconnect() started, a publication may pass its deadline, and the
\* timer still covers the operations after it. A durable exchange gets its full timeout after the commit.
\* Source: src/operations.ts (Operations, run, time, publicationDeadline, begin, end, retire, watch, rest, arm, wake)
\* Source: src/portable.ts (operationExpired)
\* Source: src/portable.ts (commitAfter, transmitDurable, releaseDurable)
\* Source: src/outboundQosOne.ts (publishing, released)
\* Tests: test/operations.test.ts, test/operation-timeout.test.ts, test/session-durable-order.test.ts
\* Mapping: Start is run, time or publicationDeadline. Finish is end, which leaves the timer as it is. Close is disconnect().
\* Commit ends operation 1 and starts operation 2 for a PUBLISH or PUBREL. The old timer can still wake first.
\* Tick is the clock, which cannot pass a due timer. Wake is wake, which marks the operations that may take longer and
\* arms the timer for the earliest other one, or retires the session.
\* Not modeled: Timer ref and unref, clock granularity, a clock that jumps past several deadlines, and the QoS 0 write
\* deadline, which QosZeroDeadline covers.
EXTENDS Naturals
CONSTANT Fault
VARIABLES now, timer, deadlines, issued, passed, closing, retired, cause, committedAt
vars == <<now, timer, deadlines, issued, passed, closing, retired, cause, committedAt>>

Ids == 1..3
Publications == {1, 2}
Budget == 2
None == 0
Active == {id \in Ids : deadlines[id] # 0}
Governed == Active \ passed
Due == {id \in Governed : deadlines[id] <= now}
Patient(id) == closing /\ id \in Publications
First(ids) == CHOOSE id \in ids : \A other \in ids : deadlines[id] <= deadlines[other]

Init == /\ now = 1 /\ timer = 0 /\ deadlines = [id \in Ids |-> 0]
        /\ issued = {} /\ passed = {} /\ closing = FALSE /\ retired = FALSE /\ cause = None /\ committedAt = None

Start(id) == /\ ~retired /\ id \notin issued /\ now <= 4
             /\ (id \in Publications => ~closing)
             /\ deadlines' = [deadlines EXCEPT ![id] = now + Budget]
             /\ timer' = IF timer = 0 THEN now + Budget ELSE timer
             /\ issued' = issued \cup {id}
             /\ UNCHANGED <<now, passed, closing, retired, cause, committedAt>>

Finish(id) == /\ id \in Active /\ ~retired
              /\ deadlines' = [deadlines EXCEPT ![id] = 0]
              /\ timer' = IF Fault = "clear" THEN 0 ELSE timer
              /\ UNCHANGED <<now, issued, passed, closing, retired, cause, committedAt>>

Commit == /\ ~retired /\ 1 \in Active /\ 2 \notin issued /\ deadlines[1] > now /\ ~closing
          /\ issued' = issued \cup {2} /\ committedAt' = now
          /\ deadlines' = [deadlines EXCEPT ![1] = 0, ![2] = IF Fault = "includeCommit" THEN deadlines[1] ELSE now + Budget]
          /\ UNCHANGED <<now, timer, passed, closing, retired, cause>>

Close == /\ ~closing /\ ~retired /\ closing' = TRUE
         /\ UNCHANGED <<now, timer, deadlines, issued, passed, retired, cause, committedAt>>

Tick == /\ ~retired /\ now < 7 /\ (timer = 0 \/ timer > now)
        /\ now' = now + 1
        /\ UNCHANGED <<timer, deadlines, issued, passed, closing, retired, cause, committedAt>>

Ending == IF Fault = "early" THEN Governed
          ELSE IF Fault = "impatient" THEN Due
          ELSE {id \in Due : ~Patient(id)}
Wake == /\ ~retired /\ timer # 0 /\ timer <= now
        /\ IF Ending # {}
           THEN /\ retired' = TRUE /\ cause' = First(Ending) /\ timer' = 0
                /\ UNCHANGED passed
           ELSE /\ passed' = passed \cup Due
                /\ timer' = IF Governed \ Due = {} \/ (Fault = "stop" /\ Due # {}) THEN 0
                            ELSE deadlines[First(Governed \ Due)]
                /\ UNCHANGED <<retired, cause>>
        /\ UNCHANGED <<now, deadlines, issued, closing, committedAt>>

Next == (\E id \in Ids : Start(id) \/ Finish(id)) \/ Commit \/ Close \/ Tick \/ Wake
Spec == Init /\ [][Next]_vars

FullExchangeTimeout == (committedAt # None /\ 2 \in Active) => deadlines[2] = committedAt + Budget
EveryDeadlineCovered == ~retired => \A id \in Governed : timer # 0 /\ timer <= deadlines[id]
NoEarlyTimeout == retired => deadlines[cause] <= now
NoLateTimeout == retired => deadlines[cause] = now
ShutdownKeepsPublications == retired => ~Patient(cause)
=============================================================================
