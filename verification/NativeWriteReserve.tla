--------------------------- MODULE NativeWriteReserve ---------------------------
\* Rule: A write is admitted only when the observed buffered byte count is valid and the write fits the budget. A
\* publication also leaves the control reserve free.
\* Source: src/nativeWriteBudget.ts (allowsNativeWrite, resolveNativeWriteLimits)
\* Source: src/transportCore.ts (connectOverBytes, send, sendPublish)
\* Source: src/nativeDrain.ts (ready, defer, drain)
\* Tests: test/native-write-config.test.ts, test/outgoing-tcp.test.ts, test/native-wait.test.ts
\* Mapping: Observe is a read of the writer's bufferedBytes, where -1 stands for a value that is negative or not a
\* safe integer. Admit is allowsNativeWrite with a budget of 4 units and a reserve of 1.
\* Wait holds one publication that cannot fit. Notify reports a drain. Submit checks the observed count again,
\* because another write may use the bytes between the notification and submission.
\* Not modeled: Other waiters and cancellation, which PublicationAdmission covers, frame overhead, the flush retry for corked TCP writes, kernel buffers, and what follows a refusal,
\* which QosOneNativeAdmission covers.
EXTENDS Integers
CONSTANT Fault
VARIABLES observed, projection, admissionObserved, lastTraffic, waiting, notified
vars == <<observed, projection, admissionObserved, lastTraffic, waiting, notified>>
Init == /\ waiting = 0 /\ notified = FALSE
        /\ observed = 0 /\ projection = 0 /\ admissionObserved = 0 /\ lastTraffic = "none"
Observe == /\ observed' \in -1..5 /\ UNCHANGED <<projection, admissionObserved, lastTraffic, waiting, notified>>
Admit == \E traffic \in {"publication", "control"}, size \in 1..4:
  /\ (observed >= 0 \/ Fault = "invalid")
  /\ size <= (IF Fault = "total" THEN 5 ELSE IF traffic = "publication" /\ Fault # "reserve" THEN 3 ELSE 4) - observed
  /\ projection' = observed + size /\ observed' = projection'
  /\ admissionObserved' = observed /\ lastTraffic' = traffic
  /\ UNCHANGED <<waiting, notified>>
Wait == /\ waiting = 0 /\ waiting' \in 1..3 /\ observed >= 0 /\ observed + waiting' > 3
        /\ UNCHANGED <<observed, projection, admissionObserved, lastTraffic, notified>>
Notify == /\ waiting > 0 /\ observed >= 0 /\ observed + waiting <= 3 /\ notified' = TRUE
          /\ UNCHANGED <<observed, projection, admissionObserved, lastTraffic, waiting>>
Submit == /\ notified /\ observed >= 0
          /\ observed + waiting <= 3 \/ Fault = "stale"
          /\ projection' = observed + waiting /\ observed' = projection'
          /\ admissionObserved' = observed /\ lastTraffic' = "publication"
          /\ waiting' = 0 /\ notified' = FALSE
Next == Observe \/ Admit \/ Wait \/ Notify \/ Submit
Spec == Init /\ [][Next]_vars
BoundedProjection == projection <= 4
PublicationHeadroom == lastTraffic = "publication" => projection <= 3
ValidObservation == lastTraffic # "none" => admissionObserved >= 0
=============================================================================
