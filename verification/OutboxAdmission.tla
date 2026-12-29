--------------------------- MODULE OutboxAdmission ---------------------------
\* Rule: Only the oldest waiting add can claim space. A drain includes earlier waiting calls
\* and ends after the worker collects their results, even if a later entry remains.
\* Source: src/outbox.ts (waitForRoom, pump, commit, drain, fence, report)
\* Source: src/outboxStore.ts (run)
\* Tests: test/outbox.test.ts
\* Mapping: Row 0 was on disk at open. Three calls arrive in order, with drain after call 2.
\* The first needs both free byte units. A result releases packet bytes but holds a slot.
\* Each turn reserves a slot until collection. A cancelled call needs no slot.
\* Not modeled: OutboxStore checks ID retries and commits. OutboxPages checks callback retries.
EXTENDS Naturals, FiniteSets
CONSTANT Fault
VARIABLE s
vars == <<s>>
Init == s = [called |-> 0, waiting |-> {}, rows |-> {0}, results |-> {}, removed |-> {},
             cancelled |-> {}, bad |-> FALSE, drain |-> "idle"]
Call ==
    /\ s.called < 3 /\ (s.called # 2 \/ s.drain # "idle")
    /\ s' = [s EXCEPT !.called = @ + 1, !.waiting = @ \cup {s.called+1}]
Start == /\ s.called = 2 /\ s.drain = "idle"
         /\ s' = [s EXCEPT !.drain = "pending"]
Oldest(i) == \A j \in s.waiting: j >= i
Fits(i) == /\ Cardinality(s.rows) < 2
           /\ Cardinality(s.rows \ s.results) + (IF 1 \in s.rows \ s.results THEN 1 ELSE 0)
                   + (IF i = 1 THEN 2 ELSE 1) <= 2
Admit == \E i \in s.waiting:
    /\ (Oldest(i) \/ Fault = "bypass") /\ Fits(i)
    /\ s' = [s EXCEPT !.waiting = @ \ {i}, !.rows = @ \cup {i}, !.bad = @ \/ ~Oldest(i)]
Cancel == \E i \in s.waiting:
    s' = [s EXCEPT !.waiting = @ \ {i}, !.cancelled = @ \cup {i}]
Decide == \E i \in s.rows \ s.results: s' = [s EXCEPT !.results = @ \cup {i}]
Collect == \E i \in s.results:
    s' = [s EXCEPT !.rows = @ \ {i}, !.results = @ \ {i}, !.removed = @ \cup {i}]
Finish ==
    /\ s.drain = "pending"
    /\ (Fault = "waiting" \/ s.waiting \cap (1..2) = {})
    /\ (IF Fault = "result" THEN s.rows \ s.results ELSE s.rows) \cap (0..2) = {}
    /\ s' = [s EXCEPT !.drain = "done"]
Next == Call \/ Start \/ Admit \/ Cancel \/ Decide \/ Collect \/ Finish
Spec == Init /\ [][Next]_vars /\ WF_vars(Next)
Order == ~s.bad
Collected == s.drain = "done" => (0..2) \subseteq (s.removed \cup s.cancelled)
Independent == s.drain = "pending" /\ (0..2) \subseteq (s.removed \cup s.cancelled) => ENABLED Finish
Progress == <> (s.drain = "done")
=============================================================================
