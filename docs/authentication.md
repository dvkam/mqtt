# Enhanced authentication and renewal

Use `enhancedAuthentication` from `mqtt/auth` when the broker requires an MQTT 5 authentication method. Pass its result as `authentication` to any client factory. The broker and the application must agree on the method and on what the bytes mean. The package supplies the MQTT exchange. Your provider supplies the credentials and verifies any proof the method requires. Use TLS or a secure WebSocket for credentials.

## Renew a token on an existing connection

[Azure Event Grid documents OAUTH2-JWT](https://learn.microsoft.com/en-us/azure/event-grid/mqtt-client-microsoft-entra-token-and-rbac) for the initial token and its renewal. Call the token source inside `start` so the value can change on each connection and renewal. The example uses a broker that accepts the token directly. Call `renew` before the current token expires.

```ts
import { enhancedAuthentication } from 'mqtt/auth';
import { createTcpClient } from 'mqtt';

export async function connectWithToken(
  host: string,
  clientId: string,
  readToken: (signal: Readonly<AbortSignal>) => Promise<string>,
) {
  const authentication = enhancedAuthentication({
    method: 'OAUTH2-JWT',
    async start({ signal }) {
      const token = await readToken(signal).catch((error: unknown) => {
        console.warn('Could not fetch the MQTT token');
        throw error;
      });
      return {
        initial: { authenticationData: new TextEncoder().encode(token) },
        challenge() {
          throw new Error('Unexpected token challenge');
        },
        verify() {
          // This method has no separate server proof. TLS verifies the server.
        },
      };
    },
  });
  const session = await createTcpClient({ host, tls: {}, clientId, authentication }).connect();
  return { session, renew: () => session.reauthenticate({ timeoutMs: 10_000 }) };
}
```

The example shows the wire exchange. Supply any other identity settings your broker requires. Try **Re-authenticate** on the [scripted broker](../playground/README.md) to watch AUTH without real credentials.

## Write a provider

A configuration can serve several clients. Each connection attempt and renewal calls `start({ phase, clientId, signal })` for a fresh exchange. The phase is `connect` or `reauthenticate`. The client identifier is the requested value at opening and the negotiated value at renewal. The signal ends when the exchange finishes or the connection closes. Pass it to pending work. The client ignores late answers.

- Return `initial` if the method sends data first. It goes in CONNECT initially and AUTH 0x19 on renewal. CONNECT accepts Authentication Data and ordered User Properties. A Reason String there fails the attempt.
- Answer each broker AUTH 0x18 in `challenge(input)`. Return an object, possibly empty, with the next `authenticationData`, `reasonString` or `userProperties`. The client fills in the method and reason 0x18. It preserves empty binary values and repeated User Properties.
- Check the final server message in `verify(input)`. It comes from successful CONNACK for a new connection and AUTH 0 for renewal. Throw or reject on a bad proof. Only a void result accepts the proof. A method without a separate proof still supplies this callback.
- Each callback may return a promise. The client calls it without a receiver. Each challenge and final input contains the method, any data, reason text and user pairs. The provider owns its copy of the binary data and can pass it to Web Crypto or clear it. Treat reason text as untrusted diagnostic input.
- The library takes the packet sequence from [MQTT 5 sections 3.15 and 4.12](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html). It checks that every AUTH and every successful CONNACK repeat the CONNECT method exactly. It rejects a second challenge or success while an answer is pending. A refusal can interrupt any challenge. It never falls back to another method.

The connection exposes `session.connection.authenticationMethod` after verification. Authentication Data stays out of the connection snapshot, diagnostics and session files. A refused CONNACK and a broker DISCONNECT still expose the broker's reason text and user pairs. Avoid logging those fields without checking them. Passing raw packet fields as factory options fails before opening the transport.

## Ordering and limits

Before successful CONNACK the client writes only AUTH or DISCONNECT after CONNECT. The connection deadline includes preparing credentials, challenges and verification. Sending AUTH refreshes the Keep Alive interval. It never extends `connectTimeoutMs`. If a ping would become necessary before acceptance the connection closes.

The client waits for the final proof and all opening writes before accepting session state, resending stored messages, delivering a publication or acknowledging it. A broker can send traffic in the same chunk as CONNACK. During verification the client charges each held packet its retained bytes plus 256 bytes for the packet and its queued work. The budget is 4 MiB or `maxPacketBytes + 256`, whichever is larger. Receive Maximum limits unacknowledged QoS 1 and 2 publications. It does not bound QoS 0 traffic. If the budget would overflow, the client ends the attempt with `ERR_MQTT_CAPACITY`. A reconnecting client can retry. A broker refusal or close ends the attempt immediately. See [Clean Start after an unanswered CONNECT](connack-agreement.md#an-unanswered-clean-start).

Only the client starts renewal. It continues normal deliveries, ping and publish exchanges under the current identity. A second renewal rejects with nonfatal `ERR_MQTT_SESSION_IN_USE`. Without a negotiated method the call rejects with `ERR_MQTT_INVALID_ARGUMENT`. The [renewal options](options.md#reauthenticate) apply to the entire exchange. Before the first AUTH, an abort, timeout, failed token request, invalid provider result or oversized initial reply leaves the connection usable. Check `error.fatal` and retry renewal before the old token expires. Once renewal is on the wire, any failure ends the connection. The client checks the complete AUTH against the broker's Maximum Packet Size and never truncates provider data.

## Failures and retries

A provider failure gives `ERR_MQTT_AUTHENTICATION`. The client omits the provider's text and cause because they may contain credentials. Record the operation that failed inside the provider, as in the token example above. Avoid logging tokens or raw errors.

If `start` throws or rejects while opening, the client has sent no CONNECT. A reconnecting client retries with its [usual delays and attempt limit](reconnect.md#retries). If credentials are permanently unavailable, abort the client signal or call `client.disconnect()` to stop retries. A malformed result during opening, a failed challenge or a failed final proof ends the connection and stops automatic retries. An invalid sequence or method gives protocol error 0x82. When it can, the client reports a local authentication failure during the exchange with DISCONNECT 0x83. See [errors](errors.md).
