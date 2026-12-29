------------------------------ MODULE OutboxStore ------------------------------
\* Rule: An add receipt requires a commit. Retrying an ID neither changes the deadline nor accepts
\* conflicting work. Report a result only after its commit and collect only after fulfillment.
\* Source: src/outboxStore.ts (openBox, run, stored)
\* Source: src/outbox.ts (request, flush, add, report)
\* Tests: test/outbox.test.ts, test/session-file.test.ts
\* Mapping: Capture reserves one unit of staging capacity. Commit inserts a live row or a result,
\* or collects a fulfilled result. Open handles have separate callback lifetimes. Crash loses a
\* pending commit and all memory, including knowledge that a callback already had an effect.
\* Not modeled: MQTT exchanges, represented by a terminal decision. Outbox checks dispatch and recovery.
\* One ID can be reused after collection with two inputs and two distinct sequences. Capacity is one row.
EXTENDS Naturals, FiniteSets
CONSTANT Fault
VARIABLE s
vars == <<s>>
Init == s = [row |-> "empty", seq |-> 0, input |-> 0, staged |-> 0, clock |-> 0,
             deadline |-> 0, original |-> 0, call |-> "idle", tx |-> "idle", epoch |-> 1,
             effects |-> {}, acknowledged |-> {}, collected |-> {}, accepted |-> {},
             reported |-> {}, twice |-> FALSE, bad |-> ""]
Idle == s.tx = "idle"
Capture ==
    /\ Idle /\ s.seq < 2 /\ s.row = "empty"
    /\ \E value \in {1,2}: s' = [s EXCEPT !.staged = value, !.tx = "add",
           !.deadline = s.clock + 1, !.original = s.clock + 1,
           !.accepted = IF Fault = "early" THEN @ \cup {s.seq+1} ELSE @]
Retry ==
    /\ Idle /\ s.row # "empty"
    /\ \E value \in {1,2}:
       s' = [s EXCEPT !.deadline = IF Fault = "refresh" /\ value = s.input THEN s.clock + 1 ELSE @,
              !.bad = CASE value # s.input /\ Fault = "conflict" -> "conflict"
                        [] value = s.input /\ s.row = "result" /\ Fault = "repeat" -> "repeat"
                        [] OTHER -> @]
Decide == /\ Idle /\ s.row = "live" /\ s.clock >= s.deadline
          /\ s' = [s EXCEPT !.tx = "result"]
Commit ==
    \/ /\ s.tx = "add"
       /\ s' = [s EXCEPT !.row = "live", !.seq = @ + 1, !.input = s.staged, !.staged = 0, !.tx = "notify"]
    \/ /\ s.tx = "result"
       /\ s' = [s EXCEPT !.row = "result", !.tx = "idle"]
    \/ /\ s.tx = "delete"
       /\ s' = [s EXCEPT !.row = "empty", !.input = 0, !.tx = "idle", !.call = "idle",
                !.collected = @ \cup {s.seq}]
Notify == /\ s.tx = "notify"
          /\ s' = [s EXCEPT !.accepted = @ \cup {s.seq}, !.tx = "idle"]
Report ==
    /\ (Idle /\ s.row = "result") \/ (Fault = "report" /\ s.tx = "result")
    /\ s.call = "idle"
    /\ s' = [s EXCEPT !.call = "running", !.reported = @ \cup {s.seq},
             !.tx = IF Fault = "delete" THEN "delete" ELSE @]
Effect == /\ s.call = "running"
          /\ s' = [s EXCEPT !.call = "effect", !.effects = @ \cup {s.seq},
                   !.twice = @ \/ s.seq \in s.effects]
Fulfill == /\ s.call = "effect"
           /\ s' = [s EXCEPT !.call = "done", !.tx = "delete", !.acknowledged = @ \cup {s.seq}]
Reject == /\ s.call = "running"
          /\ s' = [s EXCEPT !.call = "backoff", !.tx = IF Fault = "reject" THEN "delete" ELSE @]
Wake == /\ s.call = "backoff" /\ s' = [s EXCEPT !.call = "idle"]
Tick == /\ s.clock < 2 /\ s' = [s EXCEPT !.clock = @ + 1]
Crash == /\ s.epoch = 1
         /\ s' = [s EXCEPT !.epoch = 2, !.tx = "idle", !.call = "idle", !.staged = 0]
Next == Capture \/ Retry \/ Decide \/ Commit \/ Notify \/ Report \/ Effect \/ Fulfill \/ Reject \/ Wake \/ Tick \/ Crash
Spec == Init /\ [][Next]_vars
Present == IF s.row = "empty" THEN {} ELSE {s.seq}
Durable == s.accepted \subseteq (Present \cup s.collected)
Identity == s.bad = "" /\ s.deadline = s.original
Committed == s.reported \subseteq (s.collected \cup (IF s.row = "result" THEN {s.seq} ELSE {}))
Collected == s.collected \subseteq s.acknowledged
Reserved == (s.staged # 0) = (s.tx = "add") /\ (s.staged # 0 => s.row = "empty")
Once == ~s.twice
\* Once the handler succeeds and the clock advances, both rows can be collected. The second row
\* uses a deadline relative to its own admission, so allow one final tick beyond the last capture.
Progress == (Capture /\ s.clock < 2) \/ Decide \/ Commit \/ Notify \/ Report \/ Effect \/ Fulfill \/ Tick
FairSpec == Init /\ [][Progress]_vars /\ WF_vars(Progress)
Drains == <> (s.clock = 2 /\ s.row = "empty" /\ Idle)
=============================================================================
