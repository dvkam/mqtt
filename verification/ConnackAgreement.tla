--------------------------- MODULE ConnackAgreement ---------------------------
\* Rule: Without an enhanced authentication provider, CONNECT carries the Client Identifier that the client captured. A CONNACK with authentication properties,
\* with an Assigned Client Identifier that disagrees with the request, or for a session that the state refuses ends
\* the session before acceptance. An AUTH packet ends the session in every phase.
\* Source: src/portable.ts (PortableClient, receiveConnack, open, rejectProtocolInput)
\* Source: src/inboundPackets.ts (inboundPacketListener)
\* Source: src/transportCore.ts (connectOverBytes)
\* Tests: test/connack-agreement.test.ts, test/inbound-acknowledgement.test.ts, test/timeout-validation.test.ts
\* Mapping: MutateOptions is a change to the options object after connectOverBytes or the constructor copied clientId.
\* Send is open.
\* Receive is receiveConnack, where method and data stand for the two authentication properties and assigned for the
\* Assigned Client Identifier. Session agreement is the result of resume. Refuse is a nonzero reason code. Auth is the
\* auth case of the session listener. The packet listener rejects a broker 0x19 earlier.
\* Activate is open setting activation to active. Deliver is the onMessage call.
\* Not modeled: The other CONNACK properties, the string checks on the assigned identifier, and the session state and
\* its ownership, which SessionHeld covers. SessionPresentAgreement checks Session Present after Clean Start true.
CONSTANT Fault
VARIABLES requested, options, wire, phase, invalidAccepted, delivered, authSeen
vars == <<requested, options, wire, phase, invalidAccepted, delivered, authSeen>>
Init == /\ requested \in {"empty", "named"} /\ options = requested /\ wire = "none"
        /\ phase = "registered" /\ invalidAccepted = FALSE
        /\ delivered = FALSE /\ authSeen = FALSE
MutateOptions == /\ phase = "registered" /\ options # "changed" /\ options' = "changed"
                 /\ UNCHANGED <<requested, wire, phase, invalidAccepted, delivered, authSeen>>
Send == /\ phase = "registered" /\ phase' = "waiting"
        /\ wire' = IF Fault = "snapshot" THEN options ELSE requested
        /\ UNCHANGED <<requested, options, invalidAccepted, delivered, authSeen>>
AssignedValid(assigned) == IF wire = "empty" THEN assigned \in {"named", "other"}
                          ELSE assigned \in {"missing", wire}
Receive(method, data, assigned, sessionAgrees) ==
  /\ phase = "waiting"
  /\ LET valid == ~method /\ ~data /\ AssignedValid(assigned) /\ sessionAgrees
         allowed == (~method \/ Fault = "method") /\ (~data \/ Fault = "data")
                    /\ (AssignedValid(assigned) \/ Fault = "assignment")
                    /\ (sessionAgrees \/ Fault = "sessionAgreement")
     IN /\ phase' = IF allowed \/ Fault = "late" THEN "accepted" ELSE "failed"
        /\ invalidAccepted' = (~valid /\ (allowed \/ Fault = "late"))
  /\ UNCHANGED <<requested, options, wire, delivered, authSeen>>
Refuse == /\ phase = "waiting" /\ phase' = "failed"
          /\ UNCHANGED <<requested, options, wire, invalidAccepted, delivered, authSeen>>
Auth == /\ phase \in {"waiting", "accepted", "active"} /\ ~authSeen /\ authSeen' = TRUE
        /\ phase' = IF Fault = "auth" THEN phase ELSE "failed"
        /\ UNCHANGED <<requested, options, wire, invalidAccepted, delivered>>
Activate == /\ phase = "accepted" /\ phase' = "active"
            /\ UNCHANGED <<requested, options, wire, invalidAccepted, delivered, authSeen>>
Deliver == /\ phase \in {"accepted", "active"} /\ ~delivered /\ delivered' = TRUE
           /\ UNCHANGED <<requested, options, wire, phase, invalidAccepted, authSeen>>
Next == MutateOptions \/ Send \/ Refuse \/ Auth \/ Activate \/ Deliver
        \/ (\E method, data, sessionAgrees \in BOOLEAN, assigned \in {"missing", "empty", "named", "other"}:
              Receive(method, data, assigned, sessionAgrees))
Spec == Init /\ [][Next]_vars
CapturedIdentitySent == wire # "none" => wire = requested
ValidateBeforeAcceptance == ~invalidAccepted
UnsolicitedAuthRetires == authSeen => phase = "failed"
=============================================================================
