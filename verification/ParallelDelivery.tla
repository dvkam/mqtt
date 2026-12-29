----------------------------- MODULE ParallelDelivery -----------------------------
\* Rule: At most two deliveries run in a window of three. Only a fulfilled prefix can get PUBACK or PUBREC.
\* A PUBREC write waits for its predecessor, and PUBACKs that are ready leave together. PUBREC requires a committed delivery and holds credit until PUBCOMP.
\* No new work or reply starts after failure.
\* Source: src/delivery.ts (schedule, pump, drain, retire)
\* Source: src/portable.ts (receiveQosOne, deliverQosOne, deliverQosTwo, sendDurably, advanceExchange)
\* Tests: test/parallel-delivery.test.ts, test/session-durable-order.test.ts
\* Mapping: Admit models receiveQosOne, Start models pump and Finish returns a handler slot. Commit represents
\* the durable wait before PUBREC. Submit and Written bracket the operation deadline of one ordered PUBREC. A PUBACK
\* has no Written step here, because QosOneInbound covers the write that carries several of them.
\* Complete models PUBCOMP submission. Stop covers failed work, write failure, timeout or transport loss.
\* Not modeled: Serial delivery, activation, disconnect drain, retries, duplicate identifiers and session resume.
\* QosOneInbound and QosTwoInbound cover the serial path. DeliveryDrain covers disconnect. Tests cover resumed waits and repeated PUBREC.
EXTENDS Naturals, FiniteSets, Sequences
CONSTANT Fault
VARIABLE s
vars == <<s>>
Init == s = [arrived |-> 0, started |-> 0, running |-> {}, finished |-> {}, committed |-> {},
             sent |-> <<>>, writing |-> {}, complete |-> {}, stopped |-> FALSE, late |-> FALSE]

\* Arrival numbers stand for publications. The first and third require PUBREC and PUBCOMP.
Two == {1, 3}
Sent == {s.sent[i] : i \in 1..Len(s.sent)}
Credit == (Sent \ Two) \cup s.complete
Admit == /\ ~s.stopped /\ s.arrived < 4
         /\ s.arrived - Cardinality(IF Fault = "credit" THEN Sent ELSE Credit) < 3
         /\ s' = [s EXCEPT !.arrived = @ + 1]

Start == /\ ~s.stopped /\ s.started < s.arrived
         /\ Cardinality(s.running) < 2 \/ Fault = "limit"
         /\ s' = [s EXCEPT !.started = @ + 1, !.running = @ \cup {s.started + 1}]

Finish == \E i \in s.running:
          s' = [s EXCEPT !.running = @ \ {i}, !.finished = @ \cup {i}]

Commit == /\ ~s.stopped
          /\ \E i \in (s.finished \cap Two) \ s.committed:
                s' = [s EXCEPT !.committed = @ \cup {i}]

Submit == /\ ~s.stopped \/ Fault = "late"
          /\ \E i \in (1..s.started) \ Sent:
              /\ i \notin Two \/ s.writing = {} \/ Fault = "write"
              /\ i = Len(s.sent) + 1 \/ Fault = "order"
              /\ i \in s.finished \/ Fault = "early"
              /\ i \notin Two \/ i \in s.committed \/ Fault = "commit"
              /\ s' = [s EXCEPT !.sent = Append(@, i), !.writing = @ \cup ({i} \cap Two), !.late = s.stopped]

Written == /\ s.writing # {}
           /\ s' = [s EXCEPT !.writing = {}]

Complete == /\ ~s.stopped /\ \E i \in (Sent \cap Two) \ s.complete:
                 s' = [s EXCEPT !.complete = @ \cup {i}]

Stop == /\ ~s.stopped /\ s' = [s EXCEPT !.stopped = TRUE]

Next == Admit \/ Start \/ Finish \/ Commit \/ Submit \/ Written \/ Complete \/ Stop
Spec == Init /\ [][Next]_vars
HandlerLimit == Cardinality(s.running) <= 2
Window == s.arrived - Cardinality(Credit) <= 3
Fulfilled == Sent \subseteq s.finished
ArrivalOrder == \A i \in 1..Len(s.sent): s.sent[i] = i
Durable == (Sent \cap Two) \subseteq s.committed
OneWriter == Cardinality(s.writing) <= 1
Retired == ~s.late
=============================================================================
