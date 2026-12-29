------------------------------ MODULE DeliveryDrain ------------------------------
\* Rule: A disconnect abandons waiting work, without releasing its credit. A delivery that fails during
\* the drain cannot answer either. The writer skips only these gaps and can still answer a resumed delivery.
\* Source: src/delivery.ts (close, pump, schedule, drain)
\* Source: src/portable.ts (disconnect, deliverQosOne, deliverQosTwo)
\* Tests: test/parallel-delivery.test.ts
\* Mapping: Start at disconnect with 1 and 2 active, 3 discarded and 4 a resumed QoS 2 arrival.
\* Finish resolves one handler or resumed wait. Abandon represents failure or needing a new handler after
\* close. Reply models the ordered writer after a successful commit. A credit lasts until PUBCOMP.
\* Not modeled: Disconnect deadline, writes in progress, durable failures and retirement. ParallelDelivery
\* covers failures outside the drain. Progress assumes the drain remains open and the writer makes progress.
EXTENDS Naturals, Sequences, FiniteSets
CONSTANT Fault
VARIABLES running, waiting, done, dropped, sent
vars == <<running,waiting,done,dropped,sent>>
Init == /\ running = {1,2} /\ waiting = {4} /\ done = {} /\ sent = <<>>
        /\ dropped = IF Fault = "gap" THEN {} ELSE {3}
Start == /\ waiting # {} /\ Cardinality(running) < 2
         /\ running' = running \cup waiting /\ waiting' = {}
         /\ UNCHANGED <<done,dropped,sent>>
Finish == \E i \in running:
          /\ running' = running \ {i} /\ done' = done \cup {i}
          /\ UNCHANGED <<waiting,dropped,sent>>
Abandon == \E i \in running \ {4}:
           /\ running' = running \ {i}
           /\ dropped' = IF Fault = "fail" THEN dropped ELSE dropped \cup {i}
           /\ UNCHANGED <<waiting,done,sent>>
Sent == {sent[i] : i \in 1..Len(sent)}
Reply == \E i \in done \ Sent:
         /\ (1..(i-1)) \subseteq (Sent \cup dropped) \/ Fault = "skip"
         /\ sent' = Append(sent,i)
         /\ UNCHANGED <<running,waiting,done,dropped>>
Next == Start \/ Finish \/ Abandon \/ Reply
Spec == Init /\ [][Next]_vars /\ WF_vars(Next)
Order == \A i \in Sent: (1..(i-1)) \subseteq (Sent \cup dropped)
Answered == <> (4 \in Sent)
Blocked == running = {} /\ waiting = {} /\ ~ENABLED Reply
CanAnswer == Blocked => 4 \in Sent
=============================================================================
