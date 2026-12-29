------------------------------ MODULE SessionHeld ------------------------------
\* Rule: A session state continues a broker session only when it holds that session, or when the caller set
\* adoptBrokerSession. An unanswered Clean Start prevents a resume. The state keeps its exchanges until the broker
\* answers Session Present false for the Client Identifier or a reconnecting client resets the state.
\* Source: src/sessionState.ts (bindSessionState, claim, resume, drop, owner, requiresCleanStart, release)
\* Source: src/transportCore.ts (captureSessionOptions, writeConnect, adoptBrokerSession)
\* Source: src/portable.ts (receiveConnack)
\* Source: src/sessionFile.ts (beforeConnect, release)
\* Tests: test/session-resume.test.ts, test/session-store.test.ts, test/session-file.test.ts
\* Mapping: Connect is one connection. Its c is the accepted Client Identifier, including an assigned one.
\* A supplied state checks the owner in claim before the transport opens. With a positive effective interval and
\* no supplied state, receiveConnack claims a new state with owner "none" for a Clean Start under c.
\* The broker answers Session Present true when Clean Start is false and
\* it keeps a session of the Client Identifier. resume sets owner on Session Present false. On Session Present true it
\* returns the ERR_MQTT_SESSION_MISSING error for a state without owner unless adopt is set, and it continues
\* otherwise. Reset is drop, which resetSession of a reconnecting client calls. Expire is the broker discarding a
\* session. The source has no variable for held. It names the Client Identifier whose broker session the stored
\* exchanges belong to. receiveConnack checks the result before acceptance, which ConnackAgreement covers.
\* Unanswered is a Clean Start that reached the writer while the state held a session. The broker may have replaced
\* that session. Only the model knows whether it did (stale). blocked is requiresCleanStart after release. A local
\* failure before the write or a refused CONNACK leaves the state unchanged, even after an earlier lost reply.
\* A session file records the attempt before the write. A process death in that gap maps to Unanswered(c, FALSE).
\* If the process lives to see a local failure before the write, release restores the previous mark.
\* Not modeled: A second program that connects under the same Client Identifier while the state holds the session,
\* which the client cannot see. The lease that claim returns, with one connection at a time, the session epoch, and
\* the rule that a lease which was released or dropped changes nothing. test/session-store-conformance.ts states
\* those. The stored exchanges themselves and the assignment of a Client Identifier. Session Present true
\* after Clean Start true, which SessionPresentAgreement covers. The reconnecting client, which stops on
\* ERR_MQTT_SESSION_MISSING and sends Clean Start true after a reset. The Session Expiry Interval is left out too.
\* captureSessionOptions refuses Clean Start false without an interval for a state that holds no session, and the
\* client does not notice a session that another program opens after its own expired at the broker.
CONSTANT Fault
Clients == {"a", "b"}
VARIABLES owner, held, broker, unheld, refusedHeld, lost, blocked, stale, replayed
vars == <<owner, held, broker, unheld, refusedHeld, lost, blocked, stale, replayed>>
Init == /\ owner = "none" /\ held = "none"
        \* A session of an earlier process can wait at the broker under either Client Identifier.
        /\ broker \in [Clients -> BOOLEAN]
        /\ unheld = FALSE /\ refusedHeld = FALSE /\ lost = FALSE
        /\ blocked = FALSE /\ stale = FALSE /\ replayed = FALSE
Unanswered(c, accepted) ==
  /\ owner = c
  /\ broker' = [broker EXCEPT ![c] = @ \/ accepted]
  /\ stale' = (stale \/ accepted)
  /\ blocked' = (Fault # "unanswered")
  /\ UNCHANGED <<owner, held, unheld, refusedHeld, lost, replayed>>
Connect(c, clean, adopt) ==
  /\ clean \/ ~blocked
  /\ blocked' = FALSE /\ stale' = FALSE
  /\ replayed' = (replayed \/ (stale /\ broker[c] /\ ~clean))
  /\ Fault = "identity" \/ owner \in {"none", c}
  /\ LET present == broker[c] /\ ~clean
     IN IF ~present
        THEN /\ broker' = [broker EXCEPT ![c] = TRUE]
             /\ lost' = (lost \/ (held \notin {"none", c} /\ broker[held]))
             /\ held' = c
             /\ owner' = IF Fault = "establish" THEN owner ELSE c
             /\ UNCHANGED <<unheld, refusedHeld>>
        ELSE IF owner = "none" /\ ~adopt /\ Fault # "guard"
        THEN /\ refusedHeld' = (refusedHeld \/ held = c)
             /\ UNCHANGED <<owner, held, broker, unheld, lost>>
        ELSE /\ unheld' = (unheld \/ (held # c /\ ~adopt))
             /\ held' = c
             /\ owner' = c
             /\ UNCHANGED <<broker, refusedHeld, lost>>
Reset == /\ held' = "none"
         /\ blocked' = FALSE /\ stale' = FALSE
         /\ UNCHANGED replayed
         /\ owner' = IF Fault = "reset" THEN owner ELSE "none"
         /\ UNCHANGED <<broker, unheld, refusedHeld, lost>>
Expire(c) == /\ broker[c]
             /\ broker' = [broker EXCEPT ![c] = FALSE]
             /\ UNCHANGED <<owner, held, unheld, refusedHeld, lost, blocked, stale, replayed>>
Next == \/ \E c \in Clients, clean, adopt \in BOOLEAN: Connect(c, clean, adopt)
        \/ \E c \in Clients, accepted \in BOOLEAN: Unanswered(c, accepted)
        \/ Reset
        \/ \E c \in Clients: Expire(c)
Spec == Init /\ [][Next]_vars
OwnerIsHeld == owner = held
ContinuesOnlyHeld == ~unheld
ContinuesHeld == ~refusedHeld
KeepsHeld == ~lost
NoStaleReplay == ~replayed
=============================================================================
