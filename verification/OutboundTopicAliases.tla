------------------------- MODULE OutboundTopicAliases -------------------------
\* Rule: Each outbound Topic Alias is within both limits and starts with a full topic that fits the broker packet
\* limit. An alias-only frame follows a successful binding write on the same network connection.
\* Source: src/outboundTopicAliases.ts (OutboundTopicAliases, encode, settle, fallbackAfterRefusal)
\* Source: src/transportCore.ts (connectOverBytes, acceptConnection, send)
\* Source: src/portable.ts (open)
\* Source: src/wireCodec.ts (aliasPublishFrame, encodePublishWithBoundAlias)
\* Tests: test/outbound-topic-aliases.test.ts
\* Mapping: Connect allocates the table after CONNACK and before resuming. Bind reserves an alias after the broker size
\* check. Settle confirms a successful write or releases its reservation. Refuse models a native budget refusal
\* and the full-topic retry. Compact writes without a topic.
\* Not modeled: Exact byte lengths or queue sizes, packet identifiers and alias allocation order.
EXTENDS Integers
CONSTANT Fault
Aliases == 1..2
Topics == {"one", "two", "three"}
Empty == [a \in Aliases |-> "none"]
VARIABLES broker, cap, pending, ready, peer, withinLimits, fit, bound, retry
vars == <<broker, cap, pending, ready, peer, withinLimits, fit, bound, retry>>
Init == /\ broker = 0 /\ cap = 0
        /\ pending = Empty /\ ready = Empty /\ peer = Empty
        /\ withinLimits = TRUE /\ fit = TRUE /\ bound = TRUE /\ retry = TRUE
Connect == /\ broker' \in 0..2 /\ cap' \in 0..2
           /\ pending' = Empty /\ peer' = Empty
           /\ ready' = IF Fault = "carry" THEN ready ELSE Empty
           /\ UNCHANGED <<withinLimits, fit, bound, retry>>
Bind(a, t, fits) ==
  /\ ((a <= broker /\ a <= cap) \/ Fault = "limit")
  /\ pending[a] = "none" /\ ready[a] = "none"
  /\ \A b \in Aliases: pending[b] # t /\ ready[b] # t
  /\ (fits \/ Fault = "size")
  /\ pending' = [pending EXCEPT ![a] = t]
  /\ withinLimits' = (a <= broker /\ a <= cap) /\ fit' = fits
  /\ UNCHANGED <<broker, cap, ready, peer, bound, retry>>
Settle(a, written) ==
  /\ pending[a] # "none"
  /\ pending' = [pending EXCEPT ![a] = "none"]
  /\ ready' = IF written THEN [ready EXCEPT ![a] = pending[a]] ELSE ready
  /\ peer' = IF written THEN [peer EXCEPT ![a] = pending[a]] ELSE peer
  /\ UNCHANGED <<broker, cap, withinLimits, fit, bound, retry>>
Refuse(a) ==
  /\ pending[a] # "none"
  /\ pending' = [pending EXCEPT ![a] = "none"]
  /\ retry' = (Fault # "native")
  /\ UNCHANGED <<broker, cap, ready, peer, withinLimits, fit, bound>>
Compact(a) ==
  /\ (ready[a] # "none" \/ (Fault = "pending" /\ pending[a] # "none"))
  /\ bound' = (ready[a] # "none" /\ ready[a] = peer[a])
  /\ UNCHANGED <<broker, cap, pending, ready, peer, withinLimits, fit, retry>>
Next == Connect \/ (\E a \in Aliases:
  Compact(a) \/ Refuse(a) \/ (\E success \in BOOLEAN: Settle(a, success)) \/
  (\E t \in Topics, fits \in BOOLEAN: Bind(a, t, fits)))
Spec == Init /\ [][Next]_vars
NegotiatedLimit == withinLimits
BindingFits == fit
BoundOnConnection == bound
NativeRefusalRetries == retry
=============================================================================
