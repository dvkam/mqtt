---------------------------- MODULE DisconnectDrain ---------------------------
\* Rule: disconnect() accepts no new publication. It writes DISCONNECT only after the active QoS 1 exchange settled
\* or the drain deadline expired. At the deadline a publication keeps the outcome of a PUBACK that already arrived
\* unless its refusal is still waiting to become durable.
\* Source: src/portable.ts (disconnect, end, publish, fail)
\* Source: src/outboundQosOne.ts (OutboundQosOne, stop, waitForActive, finishActive, settleDirect, accept)
\* Tests: test/qos1-publish.test.ts, test/session-durable-order.test.ts
\* Mapping: Send is publish. Start is disconnect setting closing and calling stop. ObserveAck is accept recording
\* the reason code. Settle is the exchange completing. Expire is the timer in waitForActive, which calls
\* finishActive and keeps recorded acknowledgments that are ready. Settle includes the wait for commitRefusal in settleDirect
\* before reporting a refusal. Disconnect is end writing DISCONNECT. Fail is fail calling
\* retire.
\* Not modeled: More than one publication, the resends that stop drops, keep alive during the drain, and QoS 0
\* writes.
CONSTANT Fault
VARIABLES phase, publication, brokerOutcome, expired, sentAfterStop, disconnectSent, durableRefusal
vars == <<phase, publication, brokerOutcome, expired, sentAfterStop, disconnectSent, durableRefusal>>

Init == /\ phase = "active" /\ publication = "none" /\ brokerOutcome = "missing"
        /\ expired = FALSE /\ sentAfterStop = FALSE /\ disconnectSent = FALSE
        /\ durableRefusal \in BOOLEAN

Send == /\ publication = "none"
        /\ (phase = "active" \/ (Fault = "lateSend" /\ phase = "draining"))
        /\ publication' = "pending" /\ sentAfterStop' = (phase # "active")
        /\ UNCHANGED <<phase, brokerOutcome, expired, disconnectSent, durableRefusal>>

Start == /\ phase = "active" /\ phase' = "draining"
         /\ UNCHANGED <<publication, brokerOutcome, expired, sentAfterStop, disconnectSent, durableRefusal>>

ObserveAck == /\ phase \in {"active", "draining"} /\ publication = "pending" /\ brokerOutcome = "missing"
              /\ brokerOutcome' \in {"acknowledged", "refused"}
              /\ UNCHANGED <<phase, publication, expired, sentAfterStop, disconnectSent, durableRefusal>>

Settle == /\ phase \in {"active", "draining"} /\ publication = "pending" /\ brokerOutcome # "missing"
          /\ publication' = brokerOutcome
          /\ durableRefusal' = (durableRefusal \/ brokerOutcome = "refused")
          /\ UNCHANGED <<phase, brokerOutcome, expired, sentAfterStop, disconnectSent>>

OutcomeAtDeadline == IF brokerOutcome = "missing" \/ (brokerOutcome = "refused" /\ ~durableRefusal)
                     THEN "unknown" ELSE brokerOutcome

Expire == /\ phase = "draining" /\ publication = "pending"
          /\ expired' = TRUE
          /\ publication' = CASE Fault = "closedOutcome" -> "closed"
                              [] Fault = "earlyRefusal" /\ brokerOutcome = "refused" -> "refused"
                              [] OTHER -> OutcomeAtDeadline
          /\ UNCHANGED <<phase, brokerOutcome, sentAfterStop, disconnectSent, durableRefusal>>

Disconnect == /\ phase = "draining" /\ (publication # "pending" \/ Fault = "earlyDisconnect")
              /\ phase' = "disconnecting" /\ disconnectSent' = TRUE
              /\ UNCHANGED <<publication, brokerOutcome, expired, sentAfterStop, durableRefusal>>

Finish == /\ phase = "disconnecting" /\ phase' = "retired"
          /\ UNCHANGED <<publication, brokerOutcome, expired, sentAfterStop, disconnectSent, durableRefusal>>

Fail == /\ phase \in {"active", "draining"} /\ phase' = "retired"
        /\ publication' = IF publication = "pending" THEN "closed" ELSE publication
        /\ UNCHANGED <<brokerOutcome, expired, sentAfterStop, disconnectSent, durableRefusal>>

Next == Send \/ Start \/ ObserveAck \/ Settle \/ Expire \/ Disconnect \/ Finish \/ Fail
Spec == Init /\ [][Next]_vars
NoSendAfterStop == ~sentAfterStop
DrainBeforeDisconnect == disconnectSent => publication # "pending"
DeadlinePreservesOutcome == expired => publication = OutcomeAtDeadline
RefusalIsDurable == publication = "refused" => durableRefusal
=============================================================================
