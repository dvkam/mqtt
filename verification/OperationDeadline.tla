------------------------- MODULE OperationDeadline --------------------------
\* Rule: One timer covers every pending operation. Each operation keeps its own deadline. The session retires at the
\* first deadline that governs its operation. Once disconnect() started, a publication may pass its deadline, and the
\* timer still covers the operations after it.
\* Source: src/operations.ts (Operations, run, time, publicationDeadline, begin, end, retire, watch, rest, arm, wake)
\* Source: src/portable.ts (operationExpired)
\* Tests: test/operations.test.ts, test/operation-timeout.test.ts
\* Mapping: Start is run, time or publicationDeadline. Finish is end, which leaves the timer as it is. Close is disconnect().
\* Tick is the clock, which cannot pass a due timer. Wake is wake, which marks the operations that may take longer and
\* arms the timer for the earliest other one, or retires the session.
\* Not modeled: Timer ref and unref, clock granularity, a clock that jumps past several deadlines, and the QoS 0 write
\* deadline, which QosZeroDeadline covers.
EXTENDS Naturals
CONSTANT Fault
VARIABLES now, timer, deadlines, issued, passed, closing, retired, cause
vars == <<now, timer, deadlines, issued, passed, closing, retired, cause>>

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
        /\ issued = {} /\ passed = {} /\ closing = FALSE /\ retired = FALSE /\ cause = None

Start(id) == /\ ~retired /\ id \notin issued /\ now <= 4
             /\ (id \in Publications => ~closing)
             /\ deadlines' = [deadlines EXCEPT ![id] = now + Budget]
             /\ timer' = IF timer = 0 THEN now + Budget ELSE timer
             /\ issued' = issued \cup {id}
             /\ UNCHANGED <<now, passed, closing, retired, cause>>

Finish(id) == /\ id \in Active /\ ~retired
              /\ deadlines' = [deadlines EXCEPT ![id] = 0]
              /\ timer' = IF Fault = "clear" THEN 0 ELSE timer
              /\ UNCHANGED <<now, issued, passed, closing, retired, cause>>

Close == /\ ~closing /\ ~retired /\ closing' = TRUE
         /\ UNCHANGED <<now, timer, deadlines, issued, passed, retired, cause>>

Tick == /\ ~retired /\ now < 7 /\ (timer = 0 \/ timer > now)
        /\ now' = now + 1
        /\ UNCHANGED <<timer, deadlines, issued, passed, closing, retired, cause>>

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
        /\ UNCHANGED <<now, deadlines, issued, closing>>

Next == (\E id \in Ids : Start(id) \/ Finish(id)) \/ Close \/ Tick \/ Wake
Spec == Init /\ [][Next]_vars

EveryDeadlineCovered == ~retired => \A id \in Governed : timer # 0 /\ timer <= deadlines[id]
NoEarlyTimeout == retired => deadlines[cause] <= now
NoLateTimeout == retired => deadlines[cause] = now
ShutdownKeepsPublications == retired => ~Patient(cause)
=============================================================================
