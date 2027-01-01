# Publish from a Cloudflare Worker

A Worker can open a TCP connection to your broker, publish and disconnect within one request. `createTcpClient` from `durable-mqtt` works there over TLS and plain TCP, and `createBrowserClient` from `durable-mqtt/browser` works over a WebSocket.

## Publish a reading for each request

```js
import { createTcpClient } from 'durable-mqtt';

export default {
  async fetch(request, env) {
    if (request.method !== 'POST') return new Response('Send a reading with POST', { status: 405 });
    const session = await createTcpClient({
      host: env.MQTT_HOST,
      port: Number(env.MQTT_PORT),
      tls: {},
      // Two requests can run at the same time, and a broker closes the older of two connections with one identifier.
      clientId: `worker-${crypto.randomUUID()}`,
      username: env.MQTT_USERNAME,
      password: env.MQTT_PASSWORD,
      connectTimeoutMs: 5000,
    }).connect();
    try {
      const { reasonCode } = await session.publish('readings', await request.text(), { qos: 1 });
      return Response.json({ reasonCode });
    } finally {
      await session.disconnect();
    }
  },
};
```

Set `compatibility_date` in your Wrangler configuration to 2026-08-04 or later. From that date Workers have the Node modules that the TCP client needs. An older date needs the flag `nodejs_compat`. Keep the user name and the password in [secrets](https://developers.cloudflare.com/workers/configuration/secrets/). A WebSocket client needs none of the Node modules.

- **Answer after the PUBACK.** `publish()` at QoS 1 fulfills when the broker has accepted the message. If you answer the request before that, Cloudflare can stop the Worker while the message is on its way. Reason code 16 says that nobody was subscribed. To know that a subscriber processed the message, let it send an answer.
- **Open one connection for each request.** Workers do not let one request [use a socket that another one opened](https://developers.cloudflare.com/workers/runtime-apis/tcp-sockets/), so a client in a global variable fails in the next request. Connecting costs a TCP handshake, a TLS handshake and one round trip for CONNECT. If you publish from many requests, a [queue](https://developers.cloudflare.com/queues/) can collect the messages for one connection.
- **Wait for room when you send a lot.** A loop that publishes at QoS 0 can be faster than the network. With about 900 KB of unsent bytes `publish()` rejects with `ERR_MQTT_CAPACITY`. Pass [`wait: true`](../outgoing-admission.md#waiting-for-admission) to wait instead.
- **The session ends with the request.** The client asks the broker to keep no session, although a broker can decide otherwise. When `publish()` rejects, the broker may or may not have the message. Let the caller send it again with the same application identifier in the payload.

## What is different from Node

| Part | In a Worker |
| --- | --- |
| `tls` | Only `tls: {}`. Workers check the certificate against public authorities and the host name. In our tests they ignored a `ca`, a client certificate, a server name and a minimum version without an error, so `createTcpClient` throws `ERR_MQTT_INVALID_ARGUMENT` for each of them. [Workers VPC](#use-your-own-certificate-authority-beta) can check your own authority. |
| A refused certificate | `connect()` rejects with the error of the Workers runtime, which has no `code`. On Cloudflare it says `proxy request failed, cannot connect to the specified address` and does not mention the certificate. |
| `durable-mqtt/session-file`, `durable-mqtt/outbox` | Not available. They need a file and a Node worker thread. Wrangler reports the import when it builds. |
| `durable-mqtt/ws` | Not available. Use `durable-mqtt/browser`. |
| `durable-mqtt/browser` | Works, without `watchPageLifecycle`, because a Worker has no page. |
| `durable-mqtt/scram` and the other entries | They use only functions that Workers have. The check below does not cover them. |
| Where you can connect | Cloudflare [blocks](https://developers.cloudflare.com/workers/runtime-apis/tcp-sockets/) its own addresses, private networks and port 25. [Workers VPC](#use-your-own-certificate-authority-beta) reaches a private network. |

TypeScript shows the options of Node for `tls`, unless `customConditions` in your `tsconfig.json` contains `workerd`. The check when the program runs does not depend on that.

## Use your own certificate authority (beta)

`createTcpClient` cannot use a private certificate authority in a Worker. Cloudflare offers another way through [Workers VPC](https://developers.cloudflare.com/workers-vpc/configuration/vpc-services/), which is in beta, so its commands and its API can still change. You store the authority at Cloudflare and attach it to a VPC Service. The Worker opens its socket through that service, and Cloudflare checks the broker's certificate. The service reaches the broker through a [Cloudflare Tunnel](https://developers.cloudflare.com/workers-vpc/configuration/tunnel/), so the broker needs no public address.

Upload the authority, then create the service with the identifier that the upload prints. This needs Wrangler 4.164.0 or later.

```sh
npx wrangler cert upload certificate-authority --ca-cert ./ca.pem --name broker-ca
npx wrangler vpc service create mqtt-broker --type tcp --tcp-port 8883 \
  --hostname broker.internal.example --tunnel-id <TUNNEL_ID> \
  --certificate-authority <CA_CERTIFICATE_ID> --cert-verification-mode verify_full
```

`verify_full` checks the chain and the host name. `verify_ca` skips the host name. If the broker asks for a client certificate, upload it with `wrangler cert upload mtls-certificate` and add `--client-certificate <CLIENT_CERTIFICATE_ID>`. Bind the service in your Wrangler configuration:

```json
{ "vpc_services": [{ "binding": "BROKER", "service_id": "<SERVICE_ID>" }] }
```

The binding returns a socket, so the client needs a [custom transport](using-custom-transports.md):

```js
import { createTransportClient } from 'durable-mqtt/portable';

const vpcTransport = (service) => ({
  name: 'Workers VPC',
  async open(inbound, { signal, timeoutMs }) {
    signal.throwIfAborted();
    const aborted = new Promise((_, reject) => {
      signal.addEventListener('abort', () => reject(signal.reason), { once: true });
    });
    // The VPC Service decides the host and the port. Cloudflare ignores this address.
    const socket = service.connect('broker.internal.example:8883', { secureTransport: 'on' });
    // Closing waits for an attempt that is still connecting, so it needs a limit of its own.
    const release = () => Promise.race([socket.close().catch(() => {}), scheduler.wait(timeoutMs)]);
    try {
      // This rejects when the broker's certificate fails the check.
      await Promise.race([socket.opened, aborted]);
      signal.throwIfAborted();
    } catch (error) {
      await release();
      throw error;
    }
    const read = async () => {
      for await (const chunk of socket.readable) inbound.bytes(chunk);
    };
    read().then(() => inbound.end(), inbound.fail);
    const writer = socket.writable.getWriter();
    let bufferedBytes = 0;
    return {
      get bufferedBytes() {
        return bufferedBytes;
      },
      async write(bytes) {
        bufferedBytes += bytes.length;
        try {
          await writer.write(bytes);
        } finally {
          bufferedBytes -= bytes.length;
        }
      },
      async close(force) {
        if (force) writer.abort().catch(() => {});
        else await Promise.race([writer.close().catch(() => {}), scheduler.wait(timeoutMs)]);
        await release();
      },
    };
  },
});

export default {
  async fetch(request, env) {
    if (request.method !== 'POST') return new Response('Send a reading with POST', { status: 405 });
    const session = await createTransportClient(vpcTransport(env.BROKER), {
      clientId: `worker-${crypto.randomUUID()}`,
      connectTimeoutMs: 5000,
    }).connect();
    try {
      const { reasonCode } = await session.publish('readings', await request.text(), { qos: 1 });
      return Response.json({ reasonCode });
    } finally {
      await session.disconnect();
    }
  },
};
```

Keep `secureTransport: 'on'`. Without it the socket carries plain text.

## Receive messages

A Worker cannot stay connected without a request. A [Durable Object](https://developers.cloudflare.com/durable-objects/) can hold a client longer and serve many requests from one connection. An open outgoing connection keeps the object from hibernating, so you pay for the time. [For up to 15 minutes](https://developers.cloudflare.com/durable-objects/concepts/durable-object-lifecycle/) the connection also keeps the object in memory. After that Cloudflare can remove an object that gets no requests, and it can restart an object at any time. The session in memory is lost then. Put a program that must receive every message on Node, with a [session file](../session-file.md).

## What CI checks

[The check](../../test/packed/cloudflare.ts) bundles the program above with Wrangler and runs it in workerd, the runtime of Workers, against Mosquitto over TLS. It also sends messages at all three QoS levels over TCP and a WebSocket, from a Worker and from a Durable Object. One session in a Durable Object serves two requests. The check also tries a certificate for another host. The program for Workers VPC runs in workerd too, through a binding with the same `connect()` that trusts only a private test authority. We have not run it against Workers VPC itself. CI deploys nothing, so the limits and the network of Cloudflare are not part of it. Neither is the removal or the restart of a Durable Object.

## What we checked on Cloudflare

On 1 January 2027 we deployed the first program above and [a stress test](../support.md#stress-test-on-vercel-and-cloudflare) to a free account. Eight requests to the program at the same time each got reason code 0. One session in a Durable Object served three requests.

- **Certificates.** `createTcpClient` with `tls: {}` refused a certificate for another host, a self-signed one and an expired one. A host with a valid certificate passed the check.
- **CPU time.** The free plan allows [10 ms for each request](https://developers.cloudflare.com/workers/platform/limits/#cpu-time). Twelve requests to the program took 2 or 3 ms each, except four that took 12 to 20 ms, probably in a new instance of the Worker. Cloudflare let all of them finish. Two long requests that sent 60 messages per second at QoS 2 ended with error 1102, one after 69 seconds and one after 37 seconds. The log of the second one says `exceededCpu` after 820 ms of CPU time.
- **Connections.** The free plan allows [50 subrequests for each request](https://developers.cloudflare.com/workers/platform/limits/#subrequests), and each WebSocket connection counts as one. With 100 clients in one request, 50 worked and the others rejected with `Too many subrequests by single Worker invocation`.
- **A new address.** The first Worker of an account gets a new `workers.dev` name. For a few minutes its TLS handshakes failed, until Cloudflare had issued the certificate.

The program for Workers VPC was not part of this.
