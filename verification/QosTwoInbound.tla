----------------------------- MODULE QosTwoInbound -----------------------------
\* Rule: One inbound QoS 2 exchange reaches the handler at most once at a time, also across a resumed session. The
\* client sends PUBREC or PUBCOMP only for a publication whose handler fulfilled, and PUBREC in arrival order. The
\* outcome of a handler changes only the record of its own delivery, also when it settles after its connection ended. A
\* publication of this connection holds a place in the Receive Maximum until its PUBCOMP, and so does a duplicate of a
\* publication that an earlier connection recorded. A failed handler leaves no record, and a session that stopped keeps
\* the record it had. A PUBLISH without DUP for an identifier that an earlier connection recorded is a new message and
\* reaches the handler.
\* Source: src/portable.ts (receiveQosOne, deliver, deliverQosTwo, receiveRelease, answer, advanceInbound, startInbound)
\* Source: src/portable.ts (advanceExchange, disconnect)
\* Source: src/inboundQosTwo.ts (begin, delivered, failed, release, phase, outcome, clear)
\* Source: src/sessionState.ts (inbound, resume)
\* Tests: test/qos2-inbound.test.ts, test/qos2-resume.test.ts, test/qos2-held-duplicate.test.ts
\* Tests: test/qos2-inbound-fuzz.test.ts, test/receive-maximum.test.ts
\* Mapping: Publish is receiveQosOne. held is the key set of inboundExchanges. received and released hold the keys whose
\* value is acknowledged and released. limit is the Receive Maximum, and TLC checks 1 and 2. Turn is deliver, called
\* from receiveQosOne or startInbound, and the start of deliverQosTwo, which reads phase. Start is deliverQosTwo calling
\* begin and onMessage. Hold is deliverQosTwo waiting for outcome. HandlerSuccess is delivered and the start of
\* the PUBREC write, and HandlerFailure is failed, both in deliverQosTwo. ReceivedSettled is its finally block. Release
\* is receiveRelease, which calls release. Complete is advanceExchange and the start of the PUBCOMP write, and
\* CompleteSettled is that write settled in answer. Drain is disconnect. Stop is the DISCONNECT write.
\* Drop ends the connection while a handler may still run. LateSuccess and LateFailure are delivered and failed
\* for that handler, at any later time, and the outcome they report to the connection that waits. Resume and
\* Fresh are resume in the session state, and Fresh calls clear.
\* owner is the map from Packet Identifier to the token of a running delivery. It says which handler the token belongs
\* to, because at most two handlers run in the model. acked holds the identifiers whose exchange got a PUBREC, or a
\* PUBCOMP with reason 0 without one. window and order are the publications that the broker has open on this connection,
\* and the client has no copy of them. During the drain, order omits the deliveries left unanswered for a resume.
\* Replaced is a Session Present true for a broker session that replaced the
\* recorded one, which the client cannot tell from Resume. old holds the identifiers that the client still has recorded
\* from the replaced session. The broker's first PUBLISH with such an identifier has DUP 0, which is how deliverQosTwo
\* tells it from a PUBLISH that is sent again. The transit configuration removes no guard of the client. It drops the
\* assumption that this first PUBLISH arrives, and its violation of AcknowledgedIsDelivered is the known limit that
\* docs/qos2.md describes.
\* Not modeled: ParallelDelivery covers concurrent handlers. A publication that no handler takes. deliverQosTwo drops it and records it as delivered, as if a
\* handler had fulfilled at once. Also the opening and accepted phases, QoS 1 publications in the same queue, the
\* PUBCOMP for an unknown identifier, a session that continues after a protocol error or a failed handler, more
\* than one handler that outlives its connection, the timeout of a handler and of a wait, the microtask turns
\* between a failed handler of an earlier connection and the handler call that follows it, and a broker that sends
\* a PUBLISH again without the DUP flag against MQTT-3.3.1-1. The client starts a publication in the same turn
\* that frees its place in the line, and here Turn is a step of its own. Resume assumes a state that holds the
\* session. For a state that holds none, resume returns an error, which SessionHeld covers. With a session state
\* that makes its changes durable, the packet writer that sendDurably wraps waits for its commit between the
\* record and the PUBREC or PUBCOMP write. HandlerSuccess takes the record and the start of the PUBREC write as
\* one step.
EXTENDS Naturals, FiniteSets, Sequences
CONSTANT Fault
VARIABLES limit, status, slot, live, queue, held, received, released, completing, owner, waiting, handled, failed,
          window, order, drops, orphan, stale, kept, acked, old
connection == <<slot, live, queue, held, received, released, completing, window, order>>
vars == <<limit, status, connection, owner, waiting, handled, failed, drops, orphan, stale, kept, acked, old>>

Ids == {1, 2}
None == 0
\* The Packet Identifier names a publication whose exchange has not ended.
Recorded(id) == owner[id] # "none" \/ id \in waiting

\* handled counts the handler calls of the exchange that a Packet Identifier names now. failed holds the identifiers
\* whose last call failed. stale says that the exchange of the orphaned handler has ended. kept is the waiting set
\* when the session stopped. acked and old are described in the header. These six record what happened, and the
\* client has no copy of them.
Init == /\ limit \in {1, 2} /\ status = "active" /\ slot = "idle" /\ live = None /\ queue = <<>>
        /\ held = {} /\ received = {} /\ released = {} /\ completing = 0
        /\ owner = [id \in Ids |-> "none"] /\ waiting = {}
        /\ handled = [id \in Ids |-> 0] /\ failed = {}
        /\ window = {} /\ order = <<>> /\ drops = 0 /\ orphan = None /\ stale = FALSE
        /\ kept = {} /\ acked = {} /\ old = {}

Disconnected == /\ slot' = "idle" /\ live' = None /\ queue' = <<>> /\ held' = {} /\ received' = {} /\ completing' = 0
                /\ released' = {}
                /\ window' = {} /\ order' = <<>>
Retire == status' = "retired" /\ Disconnected

\* The session records the delivery under its token, then runs the handler.
Start(id) == /\ slot' = "handling" /\ live' = id
             /\ owner' = [owner EXCEPT ![id] = "live"] /\ waiting' = waiting \ {id}
             /\ handled' = [handled EXCEPT ![id] = @ + 1]
             /\ failed' = failed \ {id}
             /\ old' = old \ {id}
             /\ UNCHANGED <<received, acked>>

\* The duplicate of a publication whose handler an earlier connection started waits for that handler.
Hold(id) == /\ slot' = "holding" /\ live' = id
            /\ UNCHANGED <<owner, waiting, handled, failed, old, received, acked>>

\* PUBREC goes out without a handler call. The next publication starts when its write settled.
Answer(id) == /\ slot' = "settling" /\ live' = id /\ received' = received \cup {id} /\ acked' = acked \cup {id}
              /\ UNCHANGED <<owner, waiting, handled, failed, old>>

\* A QoS 2 PUBLISH arrives. An identifier that this connection holds makes it a duplicate, which changes nothing. Any
\* other takes a place in the Receive Maximum and waits for its turn. A PUBLISH that reuses an identifier before its
\* PUBCOMP is a protocol error.
\* An identifier in old arrives without DUP, so its PUBLISH is a new message and not a duplicate. The stale fault
\* takes it for the duplicate that its identifier suggests, as the client did before it read the DUP flag. With the
\* transit configuration the first copy of that new message can be lost with its connection. The message then arrives
\* with DUP (resent), and the client cannot tell it from the recorded publication.
\* The turn fault answers the duplicate of a delivered publication at once, although others wait before it.
Publish == \E id \in Ids, resent \in (IF Fault = "transit" THEN BOOLEAN ELSE {FALSE}):
  LET dup == Fault # "duplicate" /\ (id \notin old \/ Fault = "stale" \/ resent) IN
  /\ status = "active" \/ (status = "draining" /\ dup /\ Recorded(id))
  /\ Len(queue) < 3
  /\ UNCHANGED <<limit, slot, live, completing, owner, waiting, handled, failed, drops, orphan, stale, kept, old>>
  /\ IF id \in held \ released /\ Fault # "duplicate"
     THEN UNCHANGED <<status, queue, held, received, released, window, order, acked>>
     ELSE IF Cardinality(held) >= limit \/ id \in released
     THEN /\ status' = "retired" /\ queue' = <<>> /\ held' = {} /\ received' = {} /\ window' = {} /\ order' = <<>>
          /\ released' = {} /\ UNCHANGED acked
     ELSE /\ held' = held \cup {id} /\ window' = window \cup {id} /\ order' = Append(order, id)
          /\ UNCHANGED <<status, released>>
          /\ IF Fault = "turn" /\ dup /\ id \in waiting
             THEN received' = received \cup {id} /\ acked' = acked \cup {id} /\ UNCHANGED queue
             ELSE queue' = Append(queue, <<id, dup>>) /\ UNCHANGED <<received, acked>>

\* The oldest waiting publication starts once no handler, wait, PUBREC write or PUBCOMP write is left. The immediate
\* fault answers the duplicate of an earlier connection's handler at once, as the client did before it held that PUBREC.
Turn ==
  /\ status \in {"active", "draining"} /\ slot = "idle" /\ completing = 0 /\ queue # <<>>
  /\ queue' = Tail(queue)
  /\ UNCHANGED <<limit, status, held, released, completing, window, order, drops, orphan, stale, kept>>
  /\ LET id == Head(queue)[1]
         dup == Head(queue)[2]
     IN IF dup /\ (id \in waiting \/ (owner[id] = "orphan" /\ Fault = "immediate"))
        THEN Answer(id)
        ELSE IF dup /\ owner[id] = "orphan" THEN Hold(id)
        ELSE IF status = "active" THEN Start(id)
        ELSE UNCHANGED <<slot, live, owner, waiting, handled, failed, old, received, acked>>

\* The handler fulfilled, so its delivery waits for PUBREL. The session sends PUBREC until DISCONNECT. The slot fault gives up the
\* place in the Receive Maximum with it.
HandlerSuccess ==
  /\ slot = "handling"
  /\ IF owner[live] = "live"
     THEN owner' = [owner EXCEPT ![live] = "none"] /\ waiting' = waiting \cup {live}
     ELSE UNCHANGED <<owner, waiting>>
  /\ IF status \in {"active", "draining"}
     THEN /\ slot' = "settling" /\ acked' = acked \cup {live} /\ UNCHANGED live
          /\ IF Fault = "slot"
             THEN held' = held \ {live} /\ UNCHANGED received
             ELSE received' = received \cup {live} /\ UNCHANGED held
     ELSE slot' = "idle" /\ live' = None /\ UNCHANGED <<acked, held, received>>
  /\ UNCHANGED <<limit, status, queue, released, completing, handled, failed>>
  /\ UNCHANGED <<window, order, drops, orphan, stale, kept, old>>

\* The PUBREC write settled.
ReceivedSettled ==
  /\ slot = "settling" /\ slot' = "idle" /\ live' = None
  /\ UNCHANGED <<limit, status, queue, held, received, released, completing>>
  /\ UNCHANGED <<owner, waiting, handled, failed, window, order, drops>>
  /\ UNCHANGED <<orphan, stale, kept, acked, old>>

\* The handler failed. The delivery leaves the record and gets no PUBREC. A drain still owns shutdown.
HandlerFailure ==
  /\ slot = "handling" /\ status \in {"active", "draining", "stopping"}
  /\ owner' = IF owner[live] = "live" /\ Fault # "keep" THEN [owner EXCEPT ![live] = "none"] ELSE owner
  /\ handled' = [handled EXCEPT ![live] = @ - 1]
  /\ failed' = failed \cup {live}
  /\ IF status = "draining"
     THEN /\ slot' = "idle" /\ live' = None
          /\ order' = SelectSeq(order, LAMBDA id: id # live)
          /\ UNCHANGED <<status, queue, held, received, released, completing, window>>
     ELSE Retire
  /\ UNCHANGED <<limit, waiting, drops, orphan, stale, kept, acked, old>>

\* PUBREL arrives. A publication that waits for it leaves the record and gets PUBCOMP. A publication of this connection
\* keeps its place until Complete writes that PUBCOMP. The early fault gives the place up here, as the client did
\* before. While the publication waits for its turn, or a handler still runs for the Packet Identifier, on this
\* connection or since an earlier one, no PUBREC was sent, so the PUBREL is a protocol error. The release fault answers
\* it for the handler of an earlier connection, as the client did before. A stopped session answers nothing.
Release == \E id \in Ids:
  /\ status \in {"active", "draining"} \/ (status = "stopping" /\ Fault = "late")
  /\ IF id \in held \ (received \cup released) \/ owner[id] = "live" \/ (owner[id] = "orphan" /\ Fault # "release")
     THEN Retire /\ UNCHANGED <<limit, owner, waiting, handled, failed, drops, orphan, stale, kept, acked, old>>
     ELSE IF ~Recorded(id)
     THEN UNCHANGED vars
     ELSE /\ owner' = [owner EXCEPT ![id] = "none"] /\ waiting' = waiting \ {id}
          /\ handled' = [handled EXCEPT ![id] = 0]
          /\ stale' = (stale \/ orphan = id)
          /\ acked' = IF id \in waiting THEN acked \ {id} ELSE acked \cup {id}
          /\ old' = old \ {id}
          /\ received' = received \ {id}
          /\ released' = IF id \in held THEN released \cup {id} ELSE released
          /\ held' = IF Fault = "early" THEN held \ {id} ELSE held
          /\ completing' = IF id \in held THEN completing + 1 ELSE completing
          /\ UNCHANGED <<limit, status, slot, live, queue, window, order, failed, drops, orphan, kept>>

\* The client writes the PUBCOMP, and the publication gives up its place.
Complete == \E id \in released:
  /\ status \in {"active", "draining"}
  /\ released' = released \ {id} /\ held' = held \ {id}
  /\ window' = window \ {id} /\ order' = SelectSeq(order, LAMBDA other: other # id)
  /\ UNCHANGED <<limit, status, slot, live, queue, received, completing, owner, waiting, handled, failed, drops>>
  /\ UNCHANGED <<orphan, stale, kept, acked, old>>

\* The PUBCOMP write of a publication of this connection settled.
CompleteSettled ==
  /\ completing > Cardinality(released) /\ completing' = completing - 1
  /\ UNCHANGED <<limit, status, slot, live, queue, held, received, released>>
  /\ UNCHANGED <<owner, waiting, handled, failed, window, order, drops>>
  /\ UNCHANGED <<orphan, stale, kept, acked, old>>

\* disconnect() drops queued deliveries. Only repeats of recorded publications can enter the queue now.
Drain == /\ status = "active" /\ status' = "draining" /\ queue' = <<>>
         /\ order' = SelectSeq(order, LAMBDA id: id \notin {queue[i][1] : i \in 1..Len(queue)})
         /\ UNCHANGED <<limit, slot, live, held, received, released, completing>>
         /\ UNCHANGED <<owner, waiting, handled, failed, window, drops, orphan, stale, kept, acked, old>>

\* DISCONNECT ends all answers.
Stop == /\ status = "draining" /\ status' = "stopping" /\ queue' = <<>> /\ kept' = waiting
        /\ UNCHANGED <<limit, slot, live, held, received, released, completing>>
        /\ UNCHANGED <<owner, waiting, handled, failed, window, order, drops>>
        /\ UNCHANGED <<orphan, stale, acked, old>>

\* The connection ends. A handler that still runs keeps its token and settles later. One such handler at a time bounds
\* the model. A connection that waited for that handler leaves it running.
Drop == /\ status \in {"active", "draining", "stopping"} /\ drops < 2
        /\ slot = "handling" => orphan = None
        /\ status' = "down" /\ drops' = drops + 1
        /\ Disconnected
        /\ IF slot = "handling"
           THEN /\ orphan' = live /\ stale' = FALSE
                /\ owner' = IF owner[live] = "live" THEN [owner EXCEPT ![live] = "orphan"] ELSE owner
           ELSE UNCHANGED <<orphan, stale, owner>>
        /\ UNCHANGED <<limit, waiting, handled, failed, kept, acked, old>>

\* A connection waits for the handler of an earlier connection, and the silent fault does not tell it the outcome.
Waits == slot = "holding" /\ live = orphan /\ Fault # "silent"

\* The handler of an earlier connection fulfilled. Its delivery waits for PUBREL when the record still has its token.
\* A connection that waited for it sends PUBREC until DISCONNECT.
LateSuccess ==
  /\ orphan # None
  /\ IF owner[orphan] = "orphan"
     THEN owner' = [owner EXCEPT ![orphan] = "none"] /\ waiting' = waiting \cup {orphan}
     ELSE UNCHANGED <<owner, waiting>>
  /\ IF Waits /\ status \in {"active", "draining"}
     THEN slot' = "settling" /\ acked' = acked \cup {orphan} /\ received' = received \cup {orphan} /\ UNCHANGED live
     ELSE IF Waits
     THEN slot' = "idle" /\ live' = None /\ UNCHANGED <<acked, received>>
     ELSE UNCHANGED <<slot, live, acked, received>>
  /\ orphan' = None /\ stale' = FALSE
  /\ UNCHANGED <<limit, status, queue, held, released, completing, handled, failed, window, order, drops, kept, old>>

\* The handler of an earlier connection failed. It removes its own delivery. An active connection that waited for it
\* calls the handler again, and a stopped one leaves the publication to the next resumed session. The shared fault
\* removes whatever the Packet Identifier names now, as a record without tokens does.
LateFailure ==
  /\ orphan # None
  /\ orphan' = None /\ stale' = FALSE
  /\ UNCHANGED <<limit, status, queue, held, received, released, completing, window, drops, kept, acked, old>>
  \* The drain starts no replacement handler, so this publication gets no PUBREC on this connection.
  /\ order' = IF status = "draining" /\ owner[orphan] = "orphan"
              THEN SelectSeq(order, LAMBDA id: id # orphan) ELSE order
  /\ IF Waits /\ status = "active"
     THEN /\ slot' = "handling" /\ UNCHANGED live
          /\ owner' = [owner EXCEPT ![orphan] = "live"]
          \* The failure takes back one handler call, and the new call adds one.
          /\ failed' = failed \ {orphan} /\ UNCHANGED <<waiting, handled>>
     ELSE /\ IF Waits THEN slot' = "idle" /\ live' = None ELSE UNCHANGED <<slot, live>>
          /\ IF Fault = "shared"
             THEN owner' = [owner EXCEPT ![orphan] = "none"] /\ waiting' = waiting \ {orphan}
             ELSE /\ owner' = IF owner[orphan] = "orphan" THEN [owner EXCEPT ![orphan] = "none"] ELSE owner
                  /\ UNCHANGED waiting
          \* A failure while the exchange still runs takes back its one handler call.
          /\ handled' = IF ~stale /\ handled[orphan] > 0 THEN [handled EXCEPT ![orphan] = @ - 1] ELSE handled
          /\ failed' = IF stale THEN failed ELSE failed \cup {orphan}

\* Session Present true keeps the record.
Resume == /\ status = "down" /\ status' = "active"
          /\ IF Fault = "restart"
             THEN owner' = [id \in Ids |-> "none"] /\ waiting' = {}
             ELSE UNCHANGED <<owner, waiting>>
          /\ UNCHANGED <<limit, connection, handled, failed, drops, orphan, stale, kept, acked, old>>

\* Session Present false starts a new session, so every PUBLISH is a new message.
Fresh == /\ status = "down" /\ status' = "active"
         /\ owner' = [id \in Ids |-> "none"] /\ waiting' = {}
         /\ handled' = [id \in Ids |-> 0] /\ failed' = {} /\ acked' = {} /\ old' = {}
         /\ stale' = (stale \/ orphan # None)
         /\ UNCHANGED <<limit, connection, drops, orphan, kept>>

\* The broker lost the session, and the client never read the CONNACK that said so. The next CONNACK says Session
\* Present true for the session that replaced it, so the client keeps its record, and every exchange it names is gone.
Replaced == /\ status = "down" /\ status' = "active"
            /\ old' = {id \in Ids : Recorded(id)}
            /\ handled' = [id \in Ids |-> 0] /\ failed' = {} /\ acked' = {}
            /\ stale' = (stale \/ orphan # None)
            /\ UNCHANGED <<limit, connection, owner, waiting, drops, orphan, kept>>

Next == Publish \/ Turn \/ HandlerSuccess \/ ReceivedSettled \/ HandlerFailure \/ Release \/ Complete
        \/ CompleteSettled \/ Drain \/ Stop \/ Drop \/ LateSuccess \/ LateFailure \/ Resume \/ Fresh \/ Replaced
Spec == Init /\ [][Next]_vars

\* MQTT-4.3.3-10: one exchange delivers to the application at most once, also across a resumed session.
DeliveredOnce == \A id \in Ids : handled[id] <= 1
\* At most as many publications of this connection wait for their PUBCOMP as the Receive Maximum allows.
BoundedWindow == Cardinality(window) <= limit
\* A publication that got its PUBREC stays recorded until its PUBREL, so that PUBREL frees its place.
RecordedUntilRelease == received \subseteq waiting
\* MQTT-4.6.0-3: PUBREC packets leave in the order in which the PUBLISH packets arrived.
ReceivedInOrder == \A i, j \in 1..Len(order) : (i < j /\ order[j] \in received) => order[i] \in received \cup released
\* A failed handler leaves no record, so the next PUBLISH with its Packet Identifier is delivered.
FailedHandlerForgets == \A id \in failed : ~Recorded(id)
\* A PUBREL that the client answers leaves the record, so a stopped session still has every identifier it had.
NoAnswerAfterStop == status = "stopping" => kept \subseteq waiting
\* An acknowledged delivery has a fulfilled handler, so a handler that fails can still get the message again.
AcknowledgedIsFulfilled == acked \subseteq waiting
\* A new message gets its PUBREC only after a handler call for it, also when its identifier was recorded before.
AcknowledgedIsDelivered == \A id \in acked : handled[id] > 0
\* A connection waits only for a handler that still runs, so every wait ends with that handler.
HeldWaitsForHandler == slot = "holding" => (orphan = live /\ owner[live] = "orphan")
=============================================================================
