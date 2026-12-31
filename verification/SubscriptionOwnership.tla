-------------------------- MODULE SubscriptionOwnership --------------------------
\* Rule: Pending SUBSCRIBE and UNSUBSCRIBE exchanges stay within the filter and byte limits. Each owns its Packet
\* Identifier until its write settled and its acknowledgment arrived. Only the expected acknowledgment type settles
\* it. An invalid matching acknowledgment retires the session. A stale release does not free a reused identifier,
\* and nothing is admitted after retirement.
\* Source: src/subscriptionExchanges.ts (SubscriptionExchanges, reserve, accept, retire)
\* Source: src/packetIdentifiers.ts (PacketIdentifiers, reserve)
\* Source: src/portable.ts (changeSubscription, sendIdentified, sendDurably, rejectProtocolInput)
\* Tests: test/subscription-exchanges.test.ts, test/concurrent-subscriptions.test.ts, test/unsubscribe.test.ts
\* Tests: test/subscribe-many.test.ts, test/subscribe-many-regressions.test.ts
\* Tests: test/session-durable-order.test.ts
\* Mapping: Reserve is reserve, with one filter for subscribe() and unsubscribe() and several for a batch of subscribeMany(). Send is the settlement of sendIdentified. While sendDurably waits for a commit,
\* the request stays held between Reserve and Send. Ack is accept. Release is the release function in the
\* finally block of changeSubscription. OldCleanup is a repeated call of a release function, which the entry
\* identity check ignores. BadAck is accept returning a reason code, which the session's packet listener passes to
\* rejectProtocolInput. Retire is retire.
\* Not modeled: Reason code values, the granted QoS, Maximum Packet Size and shared subscriptions.
EXTENDS Naturals, FiniteSets
CONSTANT Fault
VARIABLES owner, started, held, sent, acked, released, cleaned, cost, filters, identifierOf, retired, terminalStarted, wrong,
          invalidSeen
vars == <<owner, started, held, sent, acked, released, cleaned, cost, filters, identifierOf, retired, terminalStarted, wrong,
          invalidSeen>>
Ids == {1, 2, 3}
Leases == {1, 2, 3}
ExpectedKind(lease) == IF lease = 2 THEN "unsuback" ELSE "suback"
Occupied == {identifier \in Ids : owner[identifier] # 0}
Owners == {owner[identifier] : identifier \in Occupied}
Bytes == (IF 1 \in Owners THEN cost[1] ELSE 0)
       + (IF 2 \in Owners THEN cost[2] ELSE 0)
       + (IF 3 \in Owners THEN cost[3] ELSE 0)
Filters == (IF 1 \in Owners THEN filters[1] ELSE 0)
         + (IF 2 \in Owners THEN filters[2] ELSE 0)
         + (IF 3 \in Owners THEN filters[3] ELSE 0)
Init == /\ owner = [identifier \in Ids |-> 0]
        /\ started = {} /\ held = {} /\ sent = {} /\ acked = {}
        /\ released = {} /\ cleaned = {} /\ cost = [lease \in Leases |-> 1] /\ filters = [lease \in Leases |-> 1]
        /\ identifierOf = [lease \in Leases |-> 1]
        /\ retired = FALSE /\ terminalStarted = {} /\ wrong = FALSE /\ invalidSeen = FALSE
Reserve == \E lease \in Leases \ started, identifier \in Ids, charge \in {1, 3}, count \in {1, 2}:
  /\ (~retired \/ Fault = "retired")
  /\ (owner[identifier] = 0 \/ Fault = "reuse")
  /\ (Filters + count <= 2 \/ Fault = "items")
  /\ (Bytes + charge <= 3 \/ Fault = "bytes")
  /\ owner' = [owner EXCEPT ![identifier] = lease]
  /\ started' = started \cup {lease} /\ held' = held \cup {lease}
  /\ cost' = [cost EXCEPT ![lease] = charge] /\ filters' = [filters EXCEPT ![lease] = count]
  /\ identifierOf' = [identifierOf EXCEPT ![lease] = identifier]
  /\ UNCHANGED <<sent, acked, released, cleaned, retired, terminalStarted, wrong, invalidSeen>>
Send == \E lease \in started \ sent:
  /\ sent' = sent \cup {lease}
  /\ UNCHANGED <<owner, started, held, acked, released, cleaned, cost, filters, identifierOf, retired, terminalStarted, wrong, invalidSeen>>
Ack == \E lease \in held \ acked, kind \in {"suback", "unsuback", "other"}:
  /\ ~retired /\ (kind = ExpectedKind(lease) \/ Fault = "kind")
  /\ acked' = acked \cup {lease}
  /\ wrong' = (wrong \/ kind # ExpectedKind(lease))
  /\ UNCHANGED <<owner, started, held, sent, released, cleaned, cost, filters, identifierOf, retired, terminalStarted, invalidSeen>>
Release == \E lease \in held:
  /\ ~retired /\ lease \in acked
  /\ (lease \in sent \/ Fault = "early")
  /\ owner' = [identifier \in Ids |-> IF owner[identifier] = lease THEN 0 ELSE owner[identifier]]
  /\ held' = held \ {lease} /\ released' = released \cup {lease}
  /\ UNCHANGED <<started, sent, acked, cleaned, cost, filters, identifierOf, retired, terminalStarted, wrong, invalidSeen>>
OldCleanup == \E lease \in released \ cleaned:
  /\ cleaned' = cleaned \cup {lease}
  /\ owner' = IF Fault = "stale" THEN [owner EXCEPT ![identifierOf[lease]] = 0] ELSE owner
  /\ UNCHANGED <<started, held, sent, acked, released, cost, filters, identifierOf, retired, terminalStarted, wrong, invalidSeen>>
RetireWith(invalid) == /\ ~retired /\ retired' = TRUE /\ terminalStarted' = started
          /\ invalidSeen' = (invalidSeen \/ invalid)
          /\ owner' = [identifier \in Ids |-> 0]
          /\ UNCHANGED <<started, held, sent, acked, released, cleaned, cost, filters, identifierOf, wrong>>
Retire == RetireWith(FALSE)
BadAck == /\ (held \ acked) # {} /\ ~retired
          /\ IF Fault = "malformed"
              THEN /\ invalidSeen' = TRUE
                   /\ UNCHANGED <<owner, started, held, sent, acked, released, cleaned, cost, filters, identifierOf, retired, terminalStarted, wrong>>
              ELSE RetireWith(TRUE)
Next == Reserve \/ Send \/ Ack \/ BadAck \/ Release \/ OldCleanup \/ Retire
Spec == Init /\ [][Next]_vars
BoundedItems == Filters <= 2
BoundedBytes == Bytes <= 3
OwnedUntilComplete == retired \/ held \subseteq Owners
NoEarlyRelease == released \subseteq (sent \cap acked)
NoWrongKind == ~wrong
InvalidMatchingAckRetires == invalidSeen => retired
NoAdmissionAfterRetirement == ~retired \/ started = terminalStarted
=============================================================================
