---------------------------- MODULE QosOneInbound ----------------------------
\* Rule: The session handles one inbound QoS 1 PUBLISH at a time, in arrival order. It holds at most as many
\* publications as its Receive Maximum allows, and a publication leaves that count when its PUBACK is submitted. It
\* keeps the PUBLISH packets that arrive between CONNACK and activation. It writes PUBACK only after the handler
\* succeeded and never after a stop. A handler failure during a graceful close does not retire the session.
\* Source: src/portable.ts (receiveQosOne, deliver, deliverQosOne, advanceInbound, startInbound, disconnect, fail)
\* Tests: test/qos1-inbound.test.ts, test/receive-maximum.test.ts
\* Mapping: Accept is receiveConnack accepting the CONNACK. Activate is open setting activation to active. Receive is
\* receiveQosOne. Start is deliver, called from receiveQosOne or startInbound. HandlerSuccess is onQosOneMessage
\* settling. AckStart is deliverQosOne taking the publication out of the count and writing PUBACK. AckSettled is its
\* finally block. Stop is disconnect. Fail is fail. HandlerFailure is the catch in deliverQosOne. Publications are
\* numbered in arrival order. limit is the Receive Maximum, and TLC checks each value from 1 to 3.
\* Not modeled: A publication that no handler takes, which gets its PUBACK with an error code in the same order. Also
\* Packet Identifier and DUP validation, redelivery after a reconnect, and the handler deadline. The
\* client starts a publication in the same turn that frees its place in the line, and here Start is a step of its own.
EXTENDS Naturals, Sequences
CONSTANT Fault
VARIABLE state
vars == <<state>>

Arrivals == 5

Init == \E limit \in 1..3 :
  state = [limit |-> limit, status |-> "opening", phase |-> "idle", current |-> 0, queue |-> <<>>, outstanding |-> 0,
           arrived |-> 0, acked |-> 0, succeeded |-> FALSE, violation |-> "none"]

Accept == /\ state.status = "opening"
          /\ state' = [state EXCEPT !.status = "accepted"]

Activate == /\ state.status = "accepted"
            /\ state' = [state EXCEPT !.status = "active", !.queue = IF Fault = "opening" THEN <<>> ELSE @]

Receive ==
    /\ state.status \in {"accepted", "active"} /\ state.arrived < Arrivals
    /\ IF state.outstanding >= state.limit /\ Fault # "budget"
       THEN state' = [state EXCEPT !.status = "retired", !.queue = <<>>]
       ELSE state' = [state EXCEPT !.arrived = @ + 1, !.outstanding = @ + 1, !.queue = Append(@, state.arrived + 1)]

\* The advance fault starts a publication while the PUBACK before it is still being written. The order fault takes the
\* newest publication.
Start ==
    /\ state.status = "active" /\ state.queue # <<>>
    /\ state.phase = "idle" \/ (Fault = "advance" /\ state.phase = "acknowledging")
    /\ LET last == Len(state.queue)
           taken == IF Fault = "order" THEN last ELSE 1
       IN state' = [state EXCEPT !.phase = "handling", !.succeeded = FALSE, !.current = state.queue[taken],
                     !.queue = IF taken = 1 THEN Tail(@) ELSE SubSeq(@, 1, last - 1),
                     !.violation = IF state.phase = "acknowledging" THEN "advance" ELSE @]

HandlerSuccess == /\ state.phase = "handling" /\ ~state.succeeded
                  /\ state' = [state EXCEPT !.succeeded = TRUE]

AckStart ==
    /\ state.phase = "handling"
    /\ (state.succeeded \/ Fault = "early")
    /\ (state.status = "active" \/ Fault = "late")
    /\ state' = [state EXCEPT !.phase = "acknowledging", !.outstanding = @ - 1, !.acked = state.current,
                  !.violation = IF state.status # "active" THEN "late"
                                ELSE IF ~state.succeeded THEN "early"
                                ELSE IF state.current # state.acked + 1 THEN "order" ELSE @]

AckSettled ==
    /\ state.phase = "acknowledging"
    /\ state' = [state EXCEPT !.phase = "idle", !.succeeded = FALSE]

Stop == /\ state.status = "active"
        /\ state' = [state EXCEPT !.status = "stopping", !.queue = IF Fault = "retention" THEN @ ELSE <<>>]

Fail == /\ state.status \in {"opening", "accepted", "active", "stopping"}
        /\ state' = [state EXCEPT !.status = "retired", !.queue = <<>>]

HandlerFailure ==
    /\ state.phase \in {"handling", "acknowledging"}
    /\ (state.status = "active" \/ (state.status = "stopping" /\ Fault = "force"))
    /\ state' = [state EXCEPT !.status = "retired", !.queue = <<>>,
                  !.violation = IF state.status = "stopping" THEN "force" ELSE @]

Next == Accept \/ Activate \/ Receive \/ Start \/ HandlerSuccess \/ AckStart \/ AckSettled \/ Stop \/ Fail \/ HandlerFailure
Spec == Init /\ [][Next]_vars

BoundedQueue == Len(state.queue) <= state.limit /\ state.outstanding <= state.limit
\* Every publication that arrived was acknowledged, is with the handler or waits.
NothingLost == state.status \in {"accepted", "active"} =>
  state.arrived = state.acked + Len(state.queue) + (IF state.phase = "handling" THEN 1 ELSE 0)
AckInOrder == state.violation # "order"
AckAfterHandler == state.violation # "early"
NoAckAfterStop == state.violation # "late"
NoDispatchBeforeAckSettles == state.violation # "advance"
TerminalClearsQueue == (state.status \in {"stopping", "retired"}) => state.queue = <<>>
GracefulCloseOwnsRetirement == state.violation # "force"
=============================================================================
