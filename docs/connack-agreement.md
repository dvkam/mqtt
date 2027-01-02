# Authentication and assigned identity agreement

The client supports a user name and password and [MQTT 5 enhanced authentication](authentication.md). Use the `authentication` option for the latter. If a JavaScript caller supplies `authenticationMethod` or `authenticationData` in the connection options, `connect()` rejects with `ERR_MQTT_INVALID_ARGUMENT` before the transport opens. An empty method or empty data counts. An explicit `undefined` has the same effect as omitting the option. A reconnecting client stops without retrying.

Without an `authentication` provider the client sends CONNECT without an Authentication Method. The shared session rejects unsolicited AUTH packets and CONNACK Authentication Method or Authentication Data properties.

The session checks these fields synchronously before marking CONNACK accepted. This prevents a coalesced publication or acknowledgment from using an invalid opening attempt. A well-formed unsolicited AUTH after CONNECT ends the attempt or session with `ERR_MQTT_PROTOCOL`. Both Node and browser clients attempt DISCONNECT 0x82. A malformed [AUTH packet](codec.md#supported-profile) fails decoding first with 0x81. Before CONNACK they close without waiting for the write.

The session also validates Receive Maximum and Maximum QoS and checks the session state before acceptance. No packets that follow a CONNACK rejected by the session state reach a handler or change the rejection. A QoS 0 PUBLISH that follows accepted CONNACK can reach `onMessage` before `connect()` resolves. Without a provider, receipt of CONNACK establishes broker acceptance even if the local CONNECT write promise is still settling. With a provider, acceptance waits for verification and every opening write. A later failure can still reject `connect()` and stop subsequent delivery. If the CONNECT write rejects, the byte core stops input as soon as it observes the rejection. QoS 1 still waits for activation. [#149](https://github.com/dvkam/mqtt/issues/149)

[MQTT 5 section 4.12](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html) forbids server AUTH and CONNACK Authentication Method when CONNECT omitted the method. Without a method the client also rejects Authentication Data. When a method was offered, successful CONNACK must echo it. A refused CONNACK need not include it.

## An unanswered Clean Start

A broker that accepts Clean Start replaces the old session, even if its CONNACK never reaches the client. Session Present on the next connection can then refer to the new session. Repeating an old PUBLISH or PUBREL there would continue an exchange the broker discarded. An old inbound QoS 2 Packet Identifier could also hide a new message.

If a `sessionState` already holds a session and the transport took a CONNECT with `cleanStart: true` without a valid answer, `connect()` with that state and `cleanStart: false` rejects with `ERR_MQTT_INVALID_ARGUMENT` before opening the transport. Read `sessionState.inFlight` for the unfinished publications. Connect with `cleanStart: true` again to start a new session and clear the old state. A [reconnecting client](reconnect.md#resuming-the-session) with `resume` retries Clean Start on its own until it has accepted a CONNACK, also after `resetSession()`.

A failure before the transport takes the write leaves the state as it was. So does a refused CONNACK. The broker processes Clean Start only when it accepts CONNECT, and a refusal says nothing about an earlier unanswered CONNECT. See [MQTT 5 sections 3.1.2.4 and 3.1.4](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html).

## Assigned identity

A successful connection with an empty requested client ID requires a nonempty Assigned Client Identifier. The session rejects NUL, unpaired surrogates and strings exceeding 65,535 UTF-8 bytes, including at custom decoded transports. These checks preserve valid surrogate pairs and U+FEFF.

For a named client, the client library accepts an identical redundant Assigned Client Identifier and rejects a changed or empty identity. This is an identity-consistency policy. The specification describes assignment for empty requested IDs but does not explicitly prohibit an identical redundant assignment for a named client.

The constructor captures the requested client ID before listener registration. Both CONNECT and agreement checks use that snapshot. Mutating caller options during registration or after send cannot change it. Validation consumes reply metadata synchronously, without retaining mutable authentication or assignment fields for later acceptance.

Refused CONNACK packets do not require an assigned identifier. Their existing refusal reason remains the result when assignment is absent. Without a provider the client rejects authentication fields before handling refusal. A later AUTH or transport close cannot replace an earlier terminal error.

The portable codec reads and writes Assigned Client Identifier in CONNACK, rejects duplicate or misplaced occurrences, and forwards it through the browser adapter. The accepted identifier is available as `session.connection.clientId`. Sessions use Clean Start true by default, and false with a [session file](session-file.md). The caller can set `cleanStart` to change that. A [reconnecting client](reconnect.md#resuming-the-session) with `resume` sends Clean Start false once it has accepted a CONNACK. Durable identity storage is tracked separately. [Connection metadata](public-types.md#broker-acknowledgment-results)

## Session Present and a second CONNACK

- A CONNACK with Session Present true after Clean Start true is a protocol error with reason code 0x82, and `connect()` rejects. After Clean Start false the client accepts Session Present false. It accepts true when the session state holds the session, and otherwise `connect()` rejects with `ERR_MQTT_SESSION_MISSING` (MQTT-3.2.2-4). [Resuming the session](reconnect.md#a-session-that-the-state-does-not-hold)
- A second CONNACK on the same connection is a protocol error with reason code 0x82, even when it repeats the first. It ends the session, or rejects `connect()` when `connect()` has not resolved yet. The client checks for it before it reads the Session Present flag, the authentication properties or the Assigned Client Identifier.

## Verification

The original agreement work ended with 54 cases. It covered every split in the portable codec, custom decoded transports, caller-option mutation, refusal ownership, coalesced success followed by AUTH, and native transport cleanup. The #149 cases exercise back-to-back QoS 0 delivery, refusal, and a CONNECT write failure after an accepted prefix. Public adapter tests also check peer closure and abort-listener removal before fixture cleanup.

Without a provider, ConnackAgreement explores empty and named requested IDs, caller-option mutation, method/data presence, four assignment classes, refusal, acceptance, activation and unsolicited AUTH. Its Deliver transition represents QoS 0 from acceptance onward. Its checks cover the captured wire identity, validation before acceptance and retirement on unsolicited AUTH. String validity is abstracted. The refusal transition represents a refusal without authentication properties. Exact Error identity, UTF-8 arithmetic, negotiated numeric bounds, native closure and server uniqueness remain outside this finite model.

SessionPresentAgreement assumes Clean Start true, and `test/session-resume.test.ts` covers both Session Present values after Clean Start false. SessionHeld covers whether a session state continues the broker's session then.

The baseline replay passed 39 configurations and detected 137 expected faults. The updated replay passes 40 and detects 143. Eight actual source faults remove method rejection, data rejection, AUTH rejection, the missing-assignment check, identity replacement rejection, the wire-ID snapshot, browser assignment forwarding or codec duplicate rejection. Each fails a regression and was restored.

Run `pnpm exec vitest run test/connack-agreement.test.ts test/portable.test.ts`. The [model notes](../verification/README.md) describe source mappings and deliberate fault checks. Broader negotiated MQTT behavior remains under #16, the [enhanced exchange](authentication.md) under #17, and codec comparison under #9/#111.
