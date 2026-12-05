---------------------------- MODULE TcpTlsHandshake --------------------------
\* Rule: MQTT starts on a TLS connection only after Node verified the certificate and, when the client offered ALPN
\* protocols, the server selected one of them. The first opening failure stays the cause. A failed opening has closed
\* the socket, cleared the timer and removed the abort listener.
\* Source: src/tcpClient.ts (openTcpSocket, connectionEvent, settle, alpnOffer, offersProtocol)
\* Source: src/transportCore.ts (connectOverBytes)
\* Source: src/packetInput.ts (PacketInput, retire)
\* Tests: test/tcp-tls.test.ts
\* Mapping: TcpConnected is the TCP connect, which resolves nothing when TLS is on. Authenticate is the
\* secureConnect event with rejectUnauthorized true, and it records whether the server selected an offered protocol.
\* alpnRequested is a non-empty alpnOffer. RefuseAlpn is connected finding that offersProtocol is false and destroying the
\* socket with ERR_MQTT_TRANSPORT before it resolves. StartMqtt is connected resolving the writer, after which the
\* core calls connectPortable. Reject is an abort, a socket error or the opening timer destroying the socket, where
\* retire keeps the first cause. NativeClose is the close event. SettleFailure is failed calling settle and
\* rejecting the open.
\* Not modeled: The certificate checks, which Node performs, the server name, the protocol version range, which Node
\* enforces, the byte comparison of protocol names, and the CONNACK result.
EXTENDS Naturals
CONSTANT Fault
VARIABLE state
vars == <<state>>

Init ==
  \E requested \in BOOLEAN:
    state = [phase |-> "opening", authenticated |-> FALSE, mqtt |-> FALSE,
             alpnRequested |-> requested, alpnAgreed |-> FALSE,
             cause |-> "none", first |-> "none", closed |-> FALSE,
             timer |-> TRUE, signal |-> TRUE, settled |-> FALSE]

TcpConnected ==
  /\ state.phase = "opening"
  /\ state' = [state EXCEPT !.phase = "tcp"]

Authenticate ==
  /\ state.phase = "tcp"
  /\ \E agreed \in BOOLEAN:
       state' = [state EXCEPT !.phase = "authenticated", !.authenticated = TRUE,
                              !.alpnAgreed = state.alpnRequested /\ agreed]

AlpnSatisfied == ~state.alpnRequested \/ state.alpnAgreed \/ Fault = "alpn"

StartMqtt ==
  /\ (state.phase = "authenticated" /\ AlpnSatisfied) \/ (Fault = "early" /\ state.phase = "tcp")
  /\ state' = [state EXCEPT !.phase = "mqtt", !.mqtt = TRUE,
                           !.timer = FALSE, !.settled = TRUE]

Reject(reason) ==
  /\ state.phase # "mqtt" /\ ~state.closed
  /\ state' = [state EXCEPT !.phase = "retired",
                 !.first = IF state.first = "none" THEN reason ELSE state.first,
                 !.cause = IF state.cause = "none" \/ Fault = "replace" THEN reason ELSE state.cause]

RefuseAlpn ==
  /\ state.phase = "authenticated" /\ ~AlpnSatisfied
  /\ Reject("alpn")

NativeClose ==
  /\ state.phase = "retired" /\ ~state.closed
  /\ state' = [state EXCEPT !.closed = TRUE, !.signal = (Fault = "leak")]

SettleFailure ==
  /\ state.closed /\ ~state.settled
  /\ state' = [state EXCEPT !.timer = FALSE, !.settled = TRUE]

Next == TcpConnected \/ Authenticate \/ StartMqtt
        \/ (\E reason \in {"abort", "native", "timeout"}: Reject(reason))
        \/ RefuseAlpn \/ NativeClose \/ SettleFailure
Spec == Init /\ [][Next]_vars

MqttRequiresAuthentication == state.mqtt => state.authenticated
MqttRequiresAlpnAgreement == state.mqtt /\ state.alpnRequested => state.alpnAgreed
FirstFailureWins == state.cause = state.first
SettledFailureReleasesResources ==
  state.settled /\ state.first # "none" => state.closed /\ ~state.timer /\ ~state.signal
=============================================================================
