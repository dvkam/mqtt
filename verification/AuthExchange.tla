----------------------------- MODULE AuthExchange -----------------------------
\* Rule: Initial delivery and renewal completion require agreement, a verified final proof and successful writes.
\* A failed exchange retires the connection. A provider answer cannot revive a retired exchange.
\* Source: src/auth.ts (createFlow, answer, send, verify, finish, retire)
\* Source: src/portable.ts (open, receiveConnack, acceptConnack, reauthenticate, fail)
\* Tests: test/auth-exchange.test.ts
\* Mapping: Start models CONNECT or a client AUTH 0x19. Challenge and Reply alternate on 0x18. Final models
\* successful CONNACK for the first exchange or AUTH 0 for renewal. Finish calls acceptConnack or resolves renewal.
\* Deliver covers held traffic during opening, and normal traffic under the previous identity during renewal.
\* Not modeled: Byte counts, packet syntax, credentials, timers, storage, and the number of challenges beyond two.
EXTENDS Naturals
CONSTANT Fault
VARIABLE s
vars == <<s>>
Init == s = [phase |-> "new", renewal |-> FALSE, authenticated |-> FALSE, pending |-> 0,
             rounds |-> 0, proof |-> FALSE, wrongMethod |-> FALSE, failed |-> FALSE,
             delivered |-> FALSE, renewed |-> FALSE]

Start == /\ s.phase = "new" \/ (s.phase = "active" /\ ~s.renewal)
         /\ s' = [s EXCEPT !.phase = "waiting", !.renewal = s.authenticated, !.pending = 1,
                          !.rounds = 0, !.proof = FALSE]

Challenge == /\ s.phase = "waiting" /\ s.rounds < 2
             /\ s' = [s EXCEPT !.phase = "responding", !.rounds = @ + 1]

Reply == /\ s.phase = "responding" \/ (Fault = "late" /\ s.phase = "closed")
         /\ s' = [s EXCEPT !.phase = "waiting", !.pending = @ + 1]

Final == /\ s.phase = "waiting"
         /\ \E matches \in BOOLEAN:
              s' = [s EXCEPT !.wrongMethod = ~matches,
                             !.phase = IF matches \/ Fault = "method" THEN "verifying" ELSE "closed"]

Verified == /\ s.phase = "verifying"
            /\ s' = [s EXCEPT !.proof = TRUE, !.phase = "verified"]

Written == /\ s.pending > 0 /\ s.phase # "closed"
           /\ s' = [s EXCEPT !.pending = @ - 1]

Finish == /\ s.phase = "verified" \/ (Fault = "proof" /\ s.phase = "verifying")
          /\ s.pending = 0 \/ Fault = "write"
          /\ s' = [s EXCEPT !.phase = "active", !.authenticated = TRUE, !.renewed = s.renewal]

Deliver == /\ s.phase # "closed"
           /\ s.authenticated \/ (Fault = "deliver" /\ s.phase = "verifying")
           /\ s' = [s EXCEPT !.delivered = TRUE]

Fail == /\ s.phase # "closed"
        /\ s' = [s EXCEPT !.phase = "closed", !.failed = TRUE]

Next == Start \/ Challenge \/ Reply \/ Final \/ Verified \/ Written \/ Finish \/ Deliver \/ Fail
Spec == Init /\ [][Next]_vars
Agreed == s.wrongMethod => s.phase = "closed"
VerifiedFirst == (s.phase = "active" \/ s.renewed) => s.proof
WritesSettled == (s.phase = "active" \/ s.renewed) => s.pending = 0
NoEarlyDelivery == s.delivered => s.authenticated
Retired == s.failed => s.phase = "closed"
=============================================================================
