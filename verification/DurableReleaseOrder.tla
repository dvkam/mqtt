---------------------------- MODULE DurableReleaseOrder ----------------------------
\* Rule: An unknown identifier reply does not pass the PUBREL that is waiting for its PUBREC to become durable.
\* Source: src/portable.ts (releaseDurable, afterReleaseCommit, answerUnknown)
\* Tests: test/session-durable-order.test.ts
\* Mapping: The known PUBREC has arrived at initialization. Commit makes it durable. Arrive is answerUnknown
\* queuing an unknown identifier reply. Write is afterReleaseCommit starting the write once its turn arrives.
\* Not modeled: Completion of the writes, session shutdown, and further arrivals after the unknown identifier reply.
CONSTANT Fault
VARIABLES durable, unknownArrived, releaseWritten, unknownWritten
vars == <<durable, unknownArrived, releaseWritten, unknownWritten>>
Init == /\ durable = FALSE /\ unknownArrived = FALSE /\ releaseWritten = FALSE /\ unknownWritten = FALSE
Commit == /\ ~durable /\ durable' = TRUE
          /\ UNCHANGED <<unknownArrived, releaseWritten, unknownWritten>>
Arrive == /\ ~unknownArrived /\ unknownArrived' = TRUE
          /\ UNCHANGED <<durable, releaseWritten, unknownWritten>>
Write == \/ /\ durable /\ ~releaseWritten /\ releaseWritten' = TRUE
            /\ UNCHANGED <<durable, unknownArrived, unknownWritten>>
         \/ /\ unknownArrived /\ ~unknownWritten /\ (releaseWritten \/ Fault = "skipTurn")
            /\ unknownWritten' = TRUE /\ UNCHANGED <<durable, unknownArrived, releaseWritten>>
Next == Commit \/ Arrive \/ Write
Spec == Init /\ [][Next]_vars
ReplyKeepsOrder == unknownWritten => releaseWritten
====================================================================================
