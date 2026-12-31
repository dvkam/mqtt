---------------------------- MODULE DurableReleaseOrder ----------------------------
\* Rule: A PUBREL for an unknown identifier follows an earlier PUBREL and precedes a later one (MQTT-4.6.0-4).
\* Source: src/portable.ts (releaseDurable, afterReleaseCommit, answerUnknown)
\* Source: src/outboundQosOne.ts (received, closeReleaseBatch, scheduleRelease, flushRelease)
\* Tests: test/session-durable-order.test.ts, test/qos2-publish.test.ts
\* Mapping: The first PUBREC needs a commit or can be answered immediately. Arrive queues an unknown reply.
\* Write follows afterReleaseCommit or the direct release queue. Later takes another PUBREC through its reply.
\* Not modeled: Write completion, session shutdown, and a separate commit for the later PUBREC.
CONSTANT Fault
VARIABLES durable, unknownArrived, releaseWritten, unknownWritten, laterWritten
vars == <<durable, unknownArrived, releaseWritten, unknownWritten, laterWritten>>
Init == /\ durable \in BOOLEAN /\ unknownArrived = FALSE /\ releaseWritten = FALSE /\ unknownWritten = FALSE /\ laterWritten = FALSE
Commit == /\ ~durable /\ durable' = TRUE
          /\ UNCHANGED <<unknownArrived, releaseWritten, unknownWritten, laterWritten>>
Arrive == /\ ~unknownArrived /\ unknownArrived' = TRUE
          /\ UNCHANGED <<durable, releaseWritten, unknownWritten, laterWritten>>
Write == \/ /\ durable /\ ~releaseWritten /\ releaseWritten' = TRUE
            /\ UNCHANGED <<durable, unknownArrived, unknownWritten, laterWritten>>
         \/ /\ unknownArrived /\ ~unknownWritten /\ (releaseWritten \/ Fault = "skipTurn")
            /\ unknownWritten' = TRUE /\ UNCHANGED <<durable, unknownArrived, releaseWritten, laterWritten>>
Later == /\ unknownArrived /\ releaseWritten /\ ~laterWritten
         /\ (unknownWritten \/ Fault = "joinEarlierBatch")
         /\ laterWritten' = TRUE /\ UNCHANGED <<durable, unknownArrived, releaseWritten, unknownWritten>>
Next == Commit \/ Arrive \/ Write \/ Later
Spec == Init /\ [][Next]_vars
ReplyKeepsOrder == (unknownWritten => releaseWritten) /\ (laterWritten => unknownWritten)
====================================================================================
