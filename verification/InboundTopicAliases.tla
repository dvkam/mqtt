-------------------------- MODULE InboundTopicAliases --------------------------
\* Rule: Inbound PUBLISH resolves only a valid alias within the advertised limit. A compact PUBLISH uses the latest
\* binding on that connection, and alias rejection fences delivery and packet diagnostics. Retirement clears bindings.
\* Source: src/inboundTopicAliases.ts (createInboundTopicResolver)
\* Source: src/packetInput.ts (PacketInput, receiveWithTopicAliases, retire, remoteEnd, detachCore)
\* Source: src/wireProperties.ts (readProperties)
\* Source: src/transportCore.ts (connectOverBytes)
\* Source: src/wireCodec.ts (encodeWithInboundTopicAliasMaximum)
\* Tests: test/inbound-publish-topic.test.ts, test/node-packet-input.test.ts
\* Mapping: Connect models a new PacketInput and its CONNECT advertisement. Receive models decoding, binding or looking
\* up a topic before handing the packet to the listener. A failure stops this input. Retire models other terminal paths.
\* Not modeled: Malformed topic bytes, duplicate properties, QoS exchanges and actual DISCONNECT writes.
EXTENDS Integers
CONSTANT Fault
Aliases == 1..2
Topics == {"one", "two"}
Empty == [a \in Aliases |-> "none"]
VARIABLES cap, table, peer, rejected, valid, correct
vars == <<cap, table, peer, rejected, valid, correct>>
Init == /\ cap = 0 /\ table = Empty /\ peer = Empty /\ rejected = TRUE
        /\ valid = TRUE /\ correct = TRUE
Connect == /\ cap' \in 0..2 /\ peer' = Empty /\ rejected' = FALSE
           /\ table' = IF Fault = "carry" THEN table ELSE Empty
           /\ UNCHANGED <<valid, correct>>
Receive(a, t) ==
  LET inRange == a \in Aliases /\ a <= cap
      expected == IF ~inRange THEN "none" ELSE IF t = "none" THEN peer[a] ELSE t
      accepted == a \in Aliases /\ (a <= cap \/ Fault = "limit")
      found == IF ~accepted THEN "none" ELSE IF t # "none" THEN t
               ELSE IF table[a] = "none" /\ Fault = "unbound" THEN "one" ELSE table[a]
  IN /\ ~rejected
     /\ rejected' = (found = "none")
     /\ valid' = (found = "none" \/ inRange)
     /\ correct' = (found = expected)
     /\ table' = IF found = "none" /\ Fault # "retain" THEN Empty
                 ELSE IF accepted /\ t # "none" THEN [table EXCEPT ![a] = t] ELSE table
     /\ peer' = IF inRange /\ t # "none" THEN [peer EXCEPT ![a] = t] ELSE peer
     /\ UNCHANGED cap
Retire == /\ ~rejected /\ rejected' = TRUE
          /\ table' = IF Fault = "retain" THEN table ELSE Empty
          /\ UNCHANGED <<cap, peer, valid, correct>>
Next == Connect \/ Retire \/ (\E a \in 0..2, t \in Topics \cup {"none"}: Receive(a, t))
Spec == Init /\ [][Next]_vars
AdvertisedLimit == valid
BoundOnConnection == correct
ReleasedOnRetirement == rejected => table = Empty
=============================================================================
