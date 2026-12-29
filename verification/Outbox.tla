-------------------------------- MODULE Outbox --------------------------------
\* Rule: Commit each group before sending it. A withdrawal restores the unsubmitted suffix as a unit.
\* A retained update waits for the previous terminal commit on its topic, even across a lost session.
\* Source: src/sessionFileWorker.ts (open, commit)
\* Source: src/outboundQosOne.ts (dispatch, resume)
\* Source: src/outboxSender.ts (dispatch, wrap)
\* Source: src/outboxStore.ts (change, clear, decide)
\* Tests: test/outbox.test.ts, test/session-file.test.ts, test/packed/outbox-gateway.ts
\* Mapping: Reserve stages a group in sequence order. Commit makes it durable. Submit hands one packet to
\* the transport. Apply is the broker effect, separate from Ack and the settlement commit. Withdraw runs
\* only before submission. Crash discards RAM. Recover chooses the broker's session independently of disk.
\* Reconnect may have one send credit for two surviving links. A second crash can interrupt recovery.
\* The implementation waits on temporary pressure. It never uses the optional nonterminal Withdraw.
\* A fresh link can leave before submission only by a terminal decision. Session loss clears all links.
\* Not modeled: SQLite internals, payloads, local admission or callback effects. OutboxStore checks local work.
\* Clock time has two values. B has two seconds left initially. A is unlimited. Deleting B leaves no value.
EXTENDS Naturals, Sequences, FiniteSets
CONSTANTS Scenario, Fault
VARIABLE s
vars == <<s>>
A == 1
B == 2
Direct == 5
Items == CASE Scenario = "mixed" -> 1..4
           [] Scenario = "direct" -> {A,B,Direct}
           [] Scenario = "other" -> {A,B,4}
           [] OTHER -> {A,B}
Retained == CASE Scenario \in {"mixed","other"} -> {A,B,4}
              [] Scenario \in {"retain","delete"} -> {A,B}
              [] OTHER -> {}
\* C is ordinary work on the same topic. The fourth entry is retained on a different topic.
Earlier(i, live) == IF i = B /\ i \in Retained THEN {A} \cap live ELSE {}
Members(q) == {q[i] : i \in 1..Len(q)}
Free(live, links) == live \ Members(links)
Eligible(live, links) == {i \in Free(live,links) : Earlier(i,live) = {}}
Index(live, links) == IF Fault = "guard" THEN Free(live,links) ELSE Eligible(live,links)
Min(set) == CHOOSE i \in set: \A j \in set: i <= j
Blank == [action |-> "idle", group |-> <<>>]
Initial == [live |-> Items, links |-> <<>>, ready |-> Index(Items,<<>>), id |-> [i \in Items |-> 0]]
Init == s = [disk |-> Initial, tx |-> Blank, phase |-> "online", lease |-> 1, limit |-> 2,
             fresh |-> {}, send |-> <<>>, wire |-> <<>>, applied |-> <<>>, elapsed |-> FALSE,
             history |-> 0, retained |-> 0, seen |-> {}, bad |-> ""]
d == s.disk
Idle == s.tx = Blank
Online == s.phase = "online" /\ Idle
Expired(i) == i = B /\ s.elapsed
\* A mandatory resend uses the smallest positive interval. A fresh expired row is never submitted.
WireLimit(i) == IF i = B /\ s.elapsed THEN 1 ELSE 2
Stage(action, group) == [s EXCEPT !.tx = [action |-> action, group |-> group]]
Reserve ==
    /\ Online /\ s.send = <<>> /\ d.ready # {} /\ Len(d.links) < s.limit
    /\ LET first == Min(d.ready)
           more == d.ready \ {first}
           group == IF Len(d.links) + 2 <= s.limit /\ more # {} /\ ~Expired(Min(more))
                    THEN <<first, Min(more)>> ELSE <<first>>
       IN /\ ~Expired(first)
          /\ s' = Stage("link",group)
Expire == /\ Online /\ B \in Free(d.live,d.links) /\ Expired(B)
          /\ s' = Stage("expire",<<B>>)
Withdraw == /\ Online /\ s.send # <<>> /\ Head(s.send) \in s.fresh
            /\ s' = Stage("withdraw",IF Fault = "withdraw" THEN <<Head(s.send)>> ELSE s.send)
Ack == /\ Online /\ s.applied # <<>>
       /\ s' = Stage("settle",<<Head(s.applied)>>)
\* A resumed active exchange can receive its original answer before a replay write. A fresh one cannot.
PriorAck == /\ Online /\ s.send # <<>> /\ s.applied = <<>> /\ s.wire = <<>>
            /\ Head(s.send) \notin s.fresh /\ Head(s.send) \in s.seen
            /\ s' = Stage("prior",<<Head(s.send)>>)
\* Reuse the lower free Packet Identifier. A direct publication may have the same tag as A.
Allocate(group) ==
    LET spare == {1,2} \ {d.id[i] : i \in Members(d.links)}
    IN [i \in Items |-> IF i = Head(group) THEN Min(spare)
                        ELSE IF i \in Members(group) THEN 2 ELSE d.id[i]]
Commit ==
    /\ ~Idle
    /\ LET action == s.tx.action
           group == s.tx.group
           rows == Members(group)
           live == IF action \in {"expire","settle","prior"} THEN d.live \ rows ELSE d.live
           links == IF action = "link" THEN d.links \o group
                    ELSE SelectSeq(d.links, LAMBDA i: i \notin rows)
           ids == IF action = "link" THEN Allocate(group)
                  ELSE [i \in Items |-> IF i \in rows THEN 0 ELSE d.id[i]]
           split == action = "clear" /\ Fault = "split" /\ rows # {}
           disk == [live |-> live, links |-> links, id |-> ids,
                    ready |-> IF split THEN d.ready ELSE Index(live,links)]
       IN s' = [s EXCEPT !.disk = disk, !.tx = Blank,
                !.phase = IF split THEN "repair" ELSE "online",
                !.send = IF action = "link" THEN group ELSE SelectSeq(@,LAMBDA i: i \notin rows),
                !.fresh = IF action = "link" THEN rows ELSE @ \ rows,
                !.applied = IF action = "settle" THEN Tail(@) ELSE @,
                !.history = IF action = "clear" /\ @ = 3 /\ ~s.elapsed THEN 4
                            ELSE IF action = "expire" /\ @ = 4 /\ A \notin Members(s.wire) THEN 5 ELSE @]
Submit ==
    /\ Online /\ s.send # <<>> /\ Len(s.wire) + Len(s.applied) < s.limit
    /\ \E i \in Members(s.send):
         /\ i = Head(s.send) \/ Fault = "writers"
         /\ i \notin s.fresh \/ ~Expired(i)
         /\ LET ttl == IF Fault = "clock" /\ i = B THEN 2 ELSE WireLimit(i)
                gap == Scenario = "ordinary" /\ i = B /\ A \in d.live /\ A \notin Members(d.links)
            IN s' = [s EXCEPT !.wire = Append(@,i), !.fresh = @ \ {i}, !.seen = @ \cup {i},
                     !.send = SelectSeq(@,LAMBDA j: i # j),
                     !.bad = CASE i # Head(s.send) -> "order"
                               [] gap /\ s.lease = 2 -> "gap"
                               [] ttl > WireLimit(i) -> "clock"
                               [] Earlier(i,d.live) # {} -> "guard"
                               [] OTHER -> @]
\* History 1 and 2 require broker application of A then B. The broker value survives session loss.
Apply ==
    /\ Online /\ s.wire # <<>>
    /\ LET i == Head(s.wire)
       IN s' = [s EXCEPT !.wire = Tail(@), !.applied = Append(@,i),
                !.retained = IF i \in Retained \cap {A,B} THEN IF i = B /\ Scenario = "delete" THEN 0 ELSE i ELSE @,
                !.history = CASE i = A /\ @ = 0 -> 1
                              [] i = B /\ @ = 1 /\ ~s.elapsed -> 2
                              [] i = A /\ @ = 5 -> 6
                              [] OTHER -> @]
Tick == /\ ~s.elapsed /\ B \in d.live
        /\ s' = [s EXCEPT !.elapsed = TRUE]
Crash ==
    /\ s.phase # "offline" /\ (s.lease = 1 \/ s.phase \in {"repair","recovering"})
    /\ s' = [s EXCEPT !.phase = "offline", !.tx = Blank, !.send = <<>>, !.wire = <<>>, !.applied = <<>>,
             !.fresh = {}, !.history = IF @ = 2 /\ {A,B} \subseteq Members(d.links) /\ ~s.elapsed THEN 3 ELSE @]
Reopen == /\ s.phase = "offline"
          /\ s' = [s EXCEPT !.phase = "recovering", !.lease = 2]
Recover ==
    /\ s.phase = "recovering" /\ Idle
    /\ \/ s' = Stage("clear",d.links)
       \/ \E n \in {1,2}: s' = [s EXCEPT !.phase = "online", !.limit = n, !.send = d.links]
Repair == /\ s.phase = "repair"
          /\ s' = [s EXCEPT !.disk.ready = Index(d.live,d.links), !.phase = "online"]
Next == Reserve \/ Commit \/ Withdraw \/ Submit \/ Apply \/ Ack \/ PriorAck \/ Expire \/ Tick \/ Crash \/ Reopen \/ Recover \/ Repair
Spec == Init /\ [][Next]_vars
\* Once the storage, broker and writer all keep making progress, a finite backlog must drain.
\* A deadline can pass between the link commit and submission. Only an unsubmitted fresh suffix can return.
FreshExpiry == s.send # <<>> /\ Expired(Head(s.send)) /\ Withdraw
Progress == Reserve \/ Commit \/ Submit \/ Apply \/ Ack \/ Expire \/ Tick \/ FreshExpiry
FairSpec == Init /\ [][Progress]_vars /\ WF_vars(Progress)
Drains == <> (d.live = {})
Linked == /\ Members(d.links) \subseteq d.live /\ Len(d.links) <= 2
          /\ Cardinality({d.id[i] : i \in Members(d.links)}) = Len(d.links)
          /\ \A i \in Items: (i \in Members(d.links)) = (d.id[i] \in {1,2})
Credit == /\ Len(s.wire) + Len(s.applied) <= s.limit
          /\ s.applied \o s.wire \o s.send = d.links \/ s.phase # "online"
Ready == d.ready = Eligible(d.live,d.links)
Guard == s.bad # "guard" /\ \A i \in Members(d.links): Earlier(i,d.live) = {}
NoRegression == ~(s.history = 6 /\ s.retained = A)
ResendOrder == s.bad # "gap"
OneWriter == s.bad # "order"
Recoverable == s.phase # "recovering" \/ d.ready = Eligible(d.live,d.links)
Lifetime == s.bad # "clock"
\* Failing these reachability probes demonstrates allowed histories, independently of the safety checks.
NoLateCopy == s.history # 6
NoBypass == ~(A \in d.live /\ B \in d.live /\ (3 \in s.seen \/ 4 \in s.seen))
=============================================================================
