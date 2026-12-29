------------------------------ MODULE OutboxPages ------------------------------
\* Rule: A callback receives a bounded page in original order. Only its fulfillment allows one
\* atomic collection of that page. Rejection retries the same page while the handle remains open.
\* Source: src/outboxStore.ts (page, run)
\* Source: src/outbox.ts (select, report)
\* Tests: test/outbox.test.ts
\* Mapping: Three distinct row sequences settle in any order. Two fit in a page. While a page is
\* running, earlier or later sequences can become available. Commit deletes the page and selects
\* its successor in one transaction. Closing a handle can leave a late callback on the old handle.
\* Not modeled: callback effects, repeated application IDs or admission. See OutboxStore.
EXTENDS Naturals, Sequences, FiniteSets
CONSTANT Fault
VARIABLE s
vars == <<s>>
Rows == 1..3
Members(p) == {p[i] : i \in DOMAIN p}
Page(r) == LET a == SelectSeq(<<1,2,3>>, LAMBDA i : i \in r)
           IN IF Len(a) < 3 THEN a ELSE SubSeq(a,1,2)
Init == s = [ready |-> {}, collected |-> {}, page |-> <<>>, offered |-> <<>>,
             stage |-> "idle", old |-> {}, epoch |-> 1, partial |-> FALSE]
Settle == \E i \in Rows \ (s.ready \cup s.collected): s' = [s EXCEPT !.ready = @ \cup {i}]
Select == /\ s.stage = "idle" /\ s.ready # {}
          /\ s' = [s EXCEPT !.stage = "running", !.page = Page(s.ready), !.offered = Page(s.ready)]
Reject == /\ s.stage = "running" /\ s' = [s EXCEPT !.stage = "backoff"]
Wake == /\ s.stage = "backoff"
        /\ s' = [s EXCEPT !.stage = "running", !.page = IF Fault = "change" THEN Page(s.ready) ELSE @]
Fulfill == /\ s.stage = "running" /\ s' = [s EXCEPT !.stage = "commit"]
Commit ==
    /\ s.stage = "commit"
    /\ LET gone == IF Fault = "split" THEN {Head(s.page)} ELSE Members(s.page)
           left == s.ready \ gone
       IN s' = [s EXCEPT !.ready = left, !.collected = @ \cup gone,
                !.partial = gone # Members(s.offered),
                !.stage = IF left = {} THEN "idle" ELSE "running",
                !.page = Page(left), !.offered = Page(left)]
Reopen ==
    /\ s.epoch = 1
    /\ s' = [s EXCEPT !.epoch = 2, !.stage = "idle", !.old = IF s.stage = "running" THEN Members(s.page) ELSE {},
             !.page = <<>>, !.offered = <<>>]
Late == /\ s.old # {} /\ s' = [s EXCEPT !.ready = IF Fault = "late" THEN @ \ s.old ELSE @,
                               !.partial = @ \/ (s.ready \cap s.old # {} /\ Fault = "late"), !.old = {}]
Progress == Settle \/ Select \/ Fulfill \/ Commit \/ Wake
Next == Progress \/ Reject \/ Reopen \/ Late
Spec == Init /\ [][Next]_vars
Stable == s.page = s.offered
Bounded == Len(s.page) <= 2 /\ s.page = Page(Members(s.page)) /\ Members(s.page) \subseteq s.ready
Atomic == ~s.partial /\ s.collected \cap s.ready = {}
FairSpec == Init /\ [][Progress]_vars /\ WF_vars(Progress)
Drains == <> (s.collected = Rows)
=============================================================================
