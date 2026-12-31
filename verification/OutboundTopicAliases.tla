------------------------- MODULE OutboundTopicAliases -------------------------
\* Rule: Each outbound Topic Alias is within both limits and starts with a full topic that fits the broker packet
\* limit. A frame without a topic reaches the broker after a binding of its alias to the same topic on the same
\* network connection. This holds when adapter code publishes during the budget check and when a binding write fails.
\* Source: src/outboundTopicAliases.ts (OutboundTopicAliases, lookup, boundTo, nextBindingId, commitBinding)
\* Source: src/transportCore.ts (connectOverBytes, acceptConnection, send, sendPublish, fits)
\* Source: src/portable.ts (open)
\* Source: src/wireCodec.ts (encodePublishBinding, encodePublishWithBoundAlias, encodeQosZeroAliasPublish)
\* Tests: test/outbound-topic-aliases.test.ts, test/outbound-topic-alias-direct.test.ts
\* Mapping: Connect allocates the table after CONNACK and before resuming. Prepare encodes a frame from the table and
\* Hand runs the rest of send or sendPublish after fits. A Send between them is a publish from adapter code during fits, and a Send
\* alone is an ordinary publish. A binding enters the table when its frame is handed over, and Refuse is a binding that
\* the write budget refused, which leaves as a frame with its topic. The wire is the FIFO writer and Deliver is the broker
\* reading it. Fail is a write that throws or rejects. The writer then rejects the writes after it until the client noticed the
\* failure, and Notice ends the connection when a binding write failed.
\* Not modeled: Exact byte lengths, packet identifiers, deferred native writes, candidate tracking and LRU order.
EXTENDS Integers, Sequences
CONSTANT Fault
Aliases == 1..2
Topics == {"one", "two", "three"}
Empty == [a \in Aliases |-> "none"]
Nothing == [kind |-> "none", alias |-> 0, topic |-> "none"]
Plain(t) == [kind |-> "plain", alias |-> 0, topic |-> t]
VARIABLES broker, cap, table, peer, wire, staged, failed, rejectedBinding, open, withinLimits, fit, routed, retry
vars == <<broker, cap, table, peer, wire, staged, failed, rejectedBinding, open, withinLimits, fit, routed, retry>>
Init == /\ broker = 0 /\ cap = 0 /\ table = Empty /\ peer = Empty /\ wire = <<>> /\ staged = Nothing
        /\ failed = FALSE /\ rejectedBinding = FALSE /\ open = TRUE
        /\ withinLimits = TRUE /\ fit = TRUE /\ routed = TRUE /\ retry = TRUE

Allowed == {a \in Aliases: (a <= broker /\ a <= cap) \/ Fault = "limit"}
\* The frames that send can encode for topic t from the table.
Frames(t) ==
  IF \E a \in Aliases: table[a] = t
  THEN {[kind |-> "compact", alias |-> a, topic |-> t]: a \in {b \in Aliases: table[b] = t}}
  ELSE {Plain(t)} \cup {[kind |-> "bind", alias |-> a, topic |-> t]: a \in Allowed}
\* The table after a binding: its alias names its topic, and the topic leaves any other alias.
Commit(tab, f) == [b \in Aliases |-> IF b = f.alias THEN f.topic ELSE IF tab[b] = f.topic THEN "none" ELSE tab[b]]

\* A frame leaves the client. A failed writer rejects it, and a rejected binding write is noticed later.
Emit(f) == IF failed
           THEN /\ wire' = wire
                /\ rejectedBinding' = (rejectedBinding \/ f.kind = "bind")
           ELSE /\ wire' = Append(wire, f)
                /\ rejectedBinding' = rejectedBinding
\* The rest of send for an encoded frame f0. A compact frame whose alias moved names its topic instead, and so does a
\* binding whose topic took an alias meanwhile.
HandOver(f0, refused) ==
  LET f1 == IF f0.kind = "compact" /\ table[f0.alias] # f0.topic /\ Fault # "recheck" THEN Plain(f0.topic) ELSE f0
      f2 == IF f1.kind = "bind" /\ \E a \in Aliases: table[a] = f1.topic THEN Plain(f1.topic) ELSE f1
      f == IF f2.kind = "bind" /\ refused THEN Plain(f2.topic) ELSE f2
  IN /\ table' = IF f2.kind = "bind" /\ (~refused \/ Fault = "native") THEN Commit(table, f2) ELSE table
     /\ retry' = (retry /\ ~(f2.kind = "bind" /\ refused /\ Fault = "native"))
     /\ Emit(f)

\* The encoded frame records the limits and the broker size check.
Encoded(f, fits) ==
  /\ (f.kind # "bind" \/ fits \/ Fault = "size")
  /\ withinLimits' = (withinLimits /\ (f.kind # "bind" \/ (f.alias <= broker /\ f.alias <= cap)))
  /\ fit' = (fit /\ (f.kind # "bind" \/ fits))

Prepare(t, f, fits) ==
  /\ open /\ staged = Nothing /\ f \in Frames(t) /\ Encoded(f, fits)
  /\ staged' = f
  \* The pending fault puts the binding into the table before its frame is handed over.
  /\ table' = IF Fault = "pending" /\ f.kind = "bind" THEN Commit(table, f) ELSE table
  /\ UNCHANGED <<broker, cap, peer, wire, failed, rejectedBinding, open, routed, retry>>
Hand(refused) ==
  /\ open /\ staged # Nothing /\ Len(wire) < 3
  /\ HandOver(staged, refused)
  /\ staged' = Nothing
  /\ UNCHANGED <<broker, cap, peer, failed, open, withinLimits, fit, routed>>
Send(t, f, fits, refused) ==
  /\ open /\ Len(wire) < 3 /\ f \in Frames(t) /\ Encoded(f, fits)
  /\ HandOver(f, refused)
  /\ UNCHANGED <<broker, cap, peer, staged, failed, open, routed>>

Deliver ==
  /\ wire # <<>>
  /\ LET f == Head(wire)
     IN /\ peer' = IF f.kind = "bind" THEN [peer EXCEPT ![f.alias] = f.topic] ELSE peer
        /\ routed' = (routed /\ (f.kind # "compact" \/ peer[f.alias] = f.topic))
  /\ wire' = Tail(wire)
  /\ UNCHANGED <<broker, cap, table, staged, failed, rejectedBinding, open, withinLimits, fit, retry>>
Fail(i) ==
  /\ i \in 1..Len(wire)
  /\ wire' = SubSeq(wire, 1, i - 1)
  /\ failed' = TRUE
  /\ rejectedBinding' = (rejectedBinding \/ \E j \in i..Len(wire): wire[j].kind = "bind")
  /\ UNCHANGED <<broker, cap, table, peer, staged, open, withinLimits, fit, routed, retry>>
\* With the reject fault the binding stays and the writer takes later writes again.
Notice ==
  /\ open /\ rejectedBinding
  /\ rejectedBinding' = FALSE
  /\ IF Fault = "reject"
     THEN /\ failed' = FALSE /\ open' = TRUE
     ELSE /\ failed' = failed /\ open' = FALSE
  /\ UNCHANGED <<broker, cap, table, peer, wire, staged, withinLimits, fit, routed, retry>>
Connect ==
  /\ broker' \in 0..2 /\ cap' \in 0..2
  /\ table' = IF Fault = "carry" THEN table ELSE Empty
  /\ peer' = Empty /\ wire' = <<>> /\ staged' = Nothing
  /\ failed' = FALSE /\ rejectedBinding' = FALSE /\ open' = TRUE
  /\ UNCHANGED <<withinLimits, fit, routed, retry>>

Next == Connect \/ Deliver \/ Notice \/ (\E i \in 1..3: Fail(i)) \/ (\E refused \in BOOLEAN: Hand(refused)) \/
  (\E t \in Topics, fits \in BOOLEAN: \E f \in Frames(t):
     Prepare(t, f, fits) \/ \E refused \in BOOLEAN: Send(t, f, fits, refused))
Spec == Init /\ [][Next]_vars
NegotiatedLimit == withinLimits
BindingFits == fit
BoundOnConnection == routed
NativeRefusalRetries == retry
=============================================================================
