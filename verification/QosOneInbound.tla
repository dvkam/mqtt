---------------------------- MODULE QosOneInbound ----------------------------
\* Rule: The default session runs one QoS 1 handler at a time, in arrival order. It holds at most as many publications
\* as its Receive Maximum allows, and a publication leaves that count when its PUBACK is submitted. It keeps the PUBLISH
\* packets that arrive between CONNACK and activation. One write carries the PUBACKs of every handler that succeeded since
\* the write before, in arrival order, and one such write is pending at a time. When the write budget has too little room
\* the write carries the first of them, and the others keep their place in the count. The session writes PUBACK only after
\* the handler succeeded, even during a drain, and never after DISCONNECT. Before a session ends it writes the PUBACKs that
\* still wait and fit. A handler failure during a graceful close does not retire the session.
\* Source: src/portable.ts (receiveQosOne, deliver, deliverQosOne, settleQosOne, startInbound, submitAcknowledgments)
\* Source: src/portable.ts (end, abort, fail)
\* Source: src/acknowledgments.ts (add, flush, end, last, settled)
\* Source: src/transportCore.ts (acknowledgments)
\* Tests: test/acknowledgments.test.ts, test/qos1-inbound.test.ts, test/qos2-inbound.test.ts, test/receive-maximum.test.ts
\* Mapping: Accept is receiveConnack accepting the CONNACK. Activate is open setting activation to active. Receive is
\* receiveQosOne. Start is deliver, called from startInbound. HandlerSuccess is onMessage settling and add keeping the
\* entry in handled. AckStart is flush taking entries out of the count and writing them. AckSettled is settled. narrow
\* says that the write budget can lack room, and a write then carries any number of the first entries. Drain is disconnect.
\* Stop is last before the DISCONNECT write. Fail is abort calling last before it closes the transport. Both submit their
\* writes in one step, because last runs in one turn and takes no new entries. HandlerFailure is the catch in deliverQosOne or settleQosOne.
\* Publications are numbered in arrival order. limit is the Receive Maximum, and TLC checks each value from 1 to 3.
\* Not modeled: ParallelDelivery covers concurrent handlers. A publication that no handler takes, which gets its PUBACK
\* with an error code in the same order. Also Packet Identifier and DUP validation, redelivery after a reconnect, the
\* handler deadline, the microtask that starts a write, the pause after slow handlers and a write that fails, which ends
\* the session without another PUBACK, and a custom transport that delivers or closes from inside a call. Tests cover those. The client starts a publication in the same turn that frees its place in the line, and here Start is a step of its own.
EXTENDS Naturals, Sequences
CONSTANT Fault
VARIABLE state
vars == <<state>>

Arrivals == 5

Init == \E limit \in 1..3, narrow \in BOOLEAN :
  state = [limit |-> limit, narrow |-> narrow, status |-> "opening", handling |-> FALSE, current |-> 0, queue |-> <<>>, outstanding |-> 0,
           arrived |-> 0, handled |-> <<>>, succeeded |-> 0, acked |-> 0, writes |-> 0, violation |-> "none"]

Open == {"active", "draining"}

\* How many of the entries that wait the last write before the end of the session can carry.
LastWrite == IF state.narrow THEN 0..Len(state.handled) ELSE {Len(state.handled)}

Accept == /\ state.status = "opening"
          /\ state' = [state EXCEPT !.status = "accepted"]

Activate == /\ state.status = "accepted"
            /\ state' = [state EXCEPT !.status = "active", !.queue = IF Fault = "opening" THEN <<>> ELSE @]

Receive ==
    /\ state.status \in {"accepted", "active"} /\ state.arrived < Arrivals
    /\ IF state.outstanding >= state.limit /\ Fault # "budget"
       THEN \E n \in LastWrite :
              state' = [state EXCEPT !.status = "retired", !.queue = <<>>, !.handled = <<>>, !.acked = @ + n]
       ELSE state' = [state EXCEPT !.arrived = @ + 1, !.outstanding = @ + 1, !.queue = Append(@, state.arrived + 1)]

\* The order fault takes the newest publication.
Start ==
    /\ state.status = "active" /\ state.queue # <<>> /\ ~state.handling
    /\ LET last == Len(state.queue)
           taken == IF Fault = "order" THEN last ELSE 1
       IN state' = [state EXCEPT !.handling = TRUE, !.current = state.queue[taken],
                     !.queue = IF taken = 1 THEN Tail(@) ELSE SubSeq(@, 1, last - 1)]

\* A handler that settles after the session ended has no PUBACK. The late fault keeps one.
HandlerSuccess ==
    /\ state.handling
    /\ state' = IF state.status \in Open \/ Fault = "late"
                THEN [state EXCEPT !.handling = FALSE, !.handled = Append(@, state.current), !.succeeded = @ + 1]
                ELSE [state EXCEPT !.handling = FALSE]

InOrder == \A i \in 1..Len(state.handled) : state.handled[i] = state.acked + i

\* The write fault does not wait for the write before. The early fault acknowledges the message of a running handler. The
\* credit fault takes entries out of the count that this write does not carry.
AckStart ==
    /\ state.handled # <<>> \/ (Fault = "early" /\ state.handling)
    /\ state.writes = 0 \/ Fault = "write"
    /\ state.status \in Open \/ Fault = "late"
    /\ \E n \in LastWrite :
       /\ n > 0 \/ state.handled = <<>>
       /\ state' = [state EXCEPT !.writes = @ + 1,
                  !.outstanding = @ - (IF Fault = "credit" THEN Len(state.handled) ELSE n),
                  !.handled = SubSeq(@, n + 1, Len(@)), !.acked = @ + n,
                  !.violation = IF state.status \notin Open THEN "late"
                                ELSE IF state.handled = <<>> THEN "early"
                                ELSE IF ~InOrder THEN "order" ELSE @]

AckSettled == /\ state.writes > 0
              /\ state' = [state EXCEPT !.writes = @ - 1]

Drain == /\ state.status = "active"
         /\ state' = [state EXCEPT !.status = "draining", !.queue = IF Fault = "retention" THEN @ ELSE <<>>]

\* The abandon fault drops the entries that wait.
Stop == /\ state.status = "draining"
        /\ \E n \in LastWrite :
             state' = [state EXCEPT !.status = "stopping", !.handled = IF Fault = "late" THEN @ ELSE <<>>,
                        !.acked = IF Fault = "abandon" THEN @ ELSE @ + n]

Fail == /\ state.status \in {"opening", "accepted", "active", "draining", "stopping"}
        /\ \E n \in LastWrite :
             state' = [state EXCEPT !.status = "retired", !.queue = <<>>, !.handled = <<>>, !.acked = @ + n]

HandlerFailure ==
    /\ state.handling
    /\ (state.status = "active" \/ (state.status \in {"draining", "stopping"} /\ Fault = "force"))
    /\ \E n \in LastWrite :
         state' = [state EXCEPT !.status = "retired", !.handling = FALSE, !.queue = <<>>, !.handled = <<>>,
                  !.acked = @ + n,
                  !.violation = IF state.status \in {"draining", "stopping"} THEN "force" ELSE @]

Next == Accept \/ Activate \/ Receive \/ Start \/ HandlerSuccess \/ AckStart \/ AckSettled
        \/ Drain \/ Stop \/ Fail \/ HandlerFailure
Spec == Init /\ [][Next]_vars

BoundedQueue == Len(state.queue) + Len(state.handled) <= state.limit /\ state.outstanding <= state.limit
\* Every publication that arrived was acknowledged, waits for its PUBACK, is with the handler or waits for it.
NothingLost == state.status \in {"accepted", "active"} =>
  state.arrived = state.acked + Len(state.handled) + Len(state.queue) + (IF state.handling THEN 1 ELSE 0)
AckInOrder == state.violation # "order"
AckAfterHandler == state.violation # "early"
NoAckAfterStop == state.violation # "late"
OneWrite == state.writes <= 1
SuccessIsAcknowledged == ~state.narrow /\ state.status \in {"stopping", "retired"} => state.acked = state.succeeded
TerminalClearsQueue == (state.status \in {"draining", "stopping", "retired"}) => state.queue = <<>>
GracefulCloseOwnsRetirement == state.violation # "force"
=============================================================================
