----------------------------- MODULE ParallelDelivery -----------------------------
\* Rule: At most two deliveries run in a window of three. Only a fulfilled prefix can get PUBACK or PUBREC. One write is
\* pending at a time. It carries one PUBREC or every PUBACK that is ready. A finished QoS 2 delivery starts its commit
\* at once, also while a write is pending. Its PUBREC follows the commit and holds credit until PUBCOMP. The PUBREC for a
\* repeated PUBLISH takes its place behind the replies to earlier arrivals, and PUBREL withdraws it.
\* No new work or reply starts after failure.
\* Source: src/delivery.ts (schedule, pump, drain, repeat, release, retire)
\* Source: src/acknowledgments.ts (add, flush, written)
\* Source: src/portable.ts (receiveQosOne, deliverQosOne, deliverQosTwo, sendDurably, advanceExchange)
\* Tests: test/parallel-delivery.test.ts, test/acknowledgments.test.ts, test/session-durable-order.test.ts
\* Mapping: Admit models receiveQosOne, Start models pump and Finish returns a handler slot. Commit represents
\* the durable wait before PUBREC. SubmitPubrec and SubmitPubacks start a write, and Written settles it.
\* Repeat is repeat for the first publication, and SubmitRepeat is its PUBREC. Complete models PUBCOMP submission.
\* Stop covers failed work, write failure, timeout or transport loss.
\* Not modeled: Serial delivery, activation, disconnect drain, retries and session resume. QosOneInbound covers a group of
\* PUBACKs that the write budget splits. QosOneInbound and QosTwoInbound cover the serial path. DeliveryDrain covers
\* disconnect. Tests cover resumed waits.
EXTENDS Naturals, FiniteSets, Sequences
CONSTANT Fault
VARIABLE s
vars == <<s>>
\* repeated is 0 without a repeated PUBLISH, and otherwise one more than the number of arrivals before it.
Init == s = [arrived |-> 0, started |-> 0, running |-> {}, finished |-> {}, committed |-> {},
             sent |-> <<>>, writes |-> 0, complete |-> {}, repeated |-> 0, stopped |-> FALSE, late |-> FALSE]

\* Arrival numbers stand for publications. The first and last require PUBREC and PUBCOMP.
Two == {1, 4}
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

\* The held fault lets the commit wait for the write before it.
Commit == /\ ~s.stopped /\ (s.writes = 0 \/ Fault # "held")
          /\ \E i \in (s.finished \cap Two) \ s.committed:
                s' = [s EXCEPT !.committed = @ \cup {i}]

CanWrite == s.writes = 0 \/ Fault = "write"
CanAnswer == ~s.stopped \/ Fault = "late"
\* The place of a repeated PUBREC comes before the reply to i.
Behind(i) == s.repeated # 0 /\ i >= s.repeated

SubmitPubrec == /\ CanAnswer /\ CanWrite
                /\ \E i \in ((1..s.started) \cap Two) \ Sent:
                    /\ i = Len(s.sent) + 1 \/ Fault = "order"
                    /\ ~Behind(i)
                    /\ i \in s.committed \/ Fault = "commit"
                    /\ s' = [s EXCEPT !.sent = Append(@, i), !.writes = @ + 1, !.late = s.stopped]

SubmitPubacks == /\ CanAnswer /\ CanWrite
                 /\ \E n \in 1..2:
                     LET first == Len(s.sent) + 1
                         group == first..(first + n - 1)
                     IN /\ group \subseteq ((1..s.started) \ Two)
                        /\ group \subseteq s.finished \/ Fault = "early"
                        /\ \A i \in group: ~Behind(i)
                        /\ s' = [s EXCEPT !.sent = @ \o [i \in 1..n |-> first + i - 1], !.writes = @ + 1, !.late = s.stopped]

Repeat == /\ ~s.stopped /\ s.repeated = 0 /\ 1 \in Sent \ s.complete
          /\ s' = [s EXCEPT !.repeated = s.arrived + 1]

\* The pass fault does not wait for the write before.
SubmitRepeat == /\ CanAnswer /\ s.repeated # 0 /\ Len(s.sent) = s.repeated - 1
                /\ s.writes = 0 \/ Fault = "pass"
                /\ s' = [s EXCEPT !.repeated = 0, !.writes = @ + 1, !.late = s.stopped]

Written == /\ s.writes > 0
           /\ s' = [s EXCEPT !.writes = @ - 1]

Complete == /\ ~s.stopped /\ \E i \in (Sent \cap Two) \ s.complete:
                 s' = [s EXCEPT !.complete = @ \cup {i}, !.repeated = IF i = 1 THEN 0 ELSE @]

Stop == /\ ~s.stopped /\ s' = [s EXCEPT !.stopped = TRUE]

Next == Admit \/ Start \/ Finish \/ Commit \/ SubmitPubrec \/ SubmitPubacks \/ Repeat \/ SubmitRepeat \/ Written
        \/ Complete \/ Stop
Spec == Init /\ [][Next]_vars
HandlerLimit == Cardinality(s.running) <= 2
Window == s.arrived - Cardinality(Credit) <= 3
Fulfilled == Sent \subseteq s.finished
ArrivalOrder == \A i \in 1..Len(s.sent): s.sent[i] = i
Durable == (Sent \cap Two) \subseteq s.committed
CommitStartsAtOnce == (~s.stopped /\ (s.finished \cap Two) \ s.committed # {}) => ENABLED Commit
OneWriter == s.writes <= 1
Retired == ~s.late
=============================================================================
