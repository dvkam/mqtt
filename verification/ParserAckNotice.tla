---------------------------- MODULE ParserAckNotice ----------------------------
\* Rule: A classified protocol rejection stops inbound reads at once. Between the CONNECT and DISCONNECT
\* writes the client submits a DISCONNECT notice. Only after CONNACK does it wait for the write or its deadline.
\* Source: src/packetInput.ts (PacketInput, push, detachCore)
\* Source: src/portable.ts (rejectProtocolInput, abort, reportProtocolError)
\* Tests: test/browser-client.test.ts, test/tcp-client.test.ts, test/malformed-packet.test.ts, test/session-file.test.ts
\* Mapping: Connect starts the CONNECT exchange. Accept is receiveConnack accepting the CONNACK. Drain is
\* disconnect setting closing. Stop is endWrites before the DISCONNECT write. Reject is PacketInput.push catching
\* a ProtocolInputError, detaching the session and calling rejectProtocolInput. ReportSettles is the DISCONNECT
\* write or its deadline in reportProtocolError. Close is the forced transport close in abort.
\* Not modeled: Peer closure, whether the write succeeded, and the bytes of the notice. The notice fits the
\* broker's Maximum Packet Size.
CONSTANT Fault
VARIABLE state
vars == <<state>>

Init == state = [phase |-> "opening", failed |-> FALSE, read |-> TRUE,
                 report |-> "none", closed |-> FALSE]
Connect == /\ state.phase = "opening" /\ ~state.failed
           /\ state' = [state EXCEPT !.phase = "connecting"]
Accept == /\ state.phase = "connecting" /\ ~state.failed
          /\ state' = [state EXCEPT !.phase = "active"]
Drain == /\ state.phase = "active" /\ ~state.failed
         /\ state' = [state EXCEPT !.phase = "draining"]
Stop == /\ state.phase = "draining" /\ ~state.failed
        /\ state' = [state EXCEPT !.phase = "graceful"]
Reject == /\ ~state.failed
          /\ state' = [state EXCEPT !.failed = TRUE, !.read = (Fault = "read"),
                        !.report = CASE state.phase = "connecting" -> IF Fault = "wait" THEN "pending" ELSE "submitted"
                                     [] state.phase = "draining" /\ Fault = "silent" -> "none"
                                     [] state.phase \in {"active", "draining"} \/ Fault = state.phase -> "pending"
                                     [] OTHER -> "none"]
ReportSettles == /\ state.report = "pending" /\ ~state.closed
                 /\ state' = [state EXCEPT !.report = "settled"]
Close == /\ state.failed /\ ~state.closed
         /\ (state.report # "pending" \/ Fault = "close")
         /\ state' = [state EXCEPT !.closed = TRUE]

Next == Connect \/ Accept \/ Drain \/ Stop \/ Reject \/ ReportSettles \/ Close
Spec == Init /\ [][Next]_vars

InputFenced == state.failed => ~state.read
NoticeBetweenWrites == (state.report # "none") = (state.failed /\ state.phase \in {"connecting", "active", "draining"})
OpeningDoesNotWait == state.failed /\ state.phase = "connecting" => state.report = "submitted"
ReportBeforeLocalClose == state.closed => state.report # "pending"
=============================================================================
