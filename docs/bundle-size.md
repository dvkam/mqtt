# Packed bundle sizes

The `packed-consumer` job builds each application separately against the installed tarball. The browser builds with and without [enhanced authentication](authentication.md) check that only a consumer of `durable-mqtt/auth` includes the provider implementation. The same check keeps the parallel delivery queue out of applications that do not import [durable-mqtt/delivery](qos1-receive.md#parallel-delivery), and [batches](qos1-receive.md#batches) out of those that use only `parallel`. Its summary gives the minified and gzip sizes in bytes, with a limit for each. The job fails if either size exceeds its limit.

## Baseline

Two installations of the tarball from [edad390](https://github.com/dvkam/mqtt/commit/edad390ced6edd5d85d3deb7c0ab8fcdac93bc10) in different directories gave identical JavaScript for each application.

| Application | What the application imports | Minified bytes | Gzip bytes |
| --- | --- | ---: | ---: |
| Browser | `createBrowserClient` from `durable-mqtt/browser` | 93,719 | 25,960 |
| Reconnecting browser | `createBrowserClient` and `createReconnectingClient` from `durable-mqtt/browser` | 101,665 | 28,582 |
| Codec | `encodePacket` and `PacketDecoder` from `durable-mqtt/codec` | 26,542 | 7,659 |
| Node TCP | `createTcpClient` from `durable-mqtt` | 93,538 | 26,028 |

Each browser application exports a function that opens an MQTT 5 connection over the browser's WebSocket with a URL and a client identifier. Only the second includes automatic reconnection. The codec and Node applications re-export the listed functions and class. Node supplies `node:net` and `node:tls` at runtime. The sizes cover one JavaScript file per application and exclude source maps and HTTP headers.

The following sizes include the changes to [the first connection](measurements.md#client-creation-through-the-first-message-in-a-fresh-browser) after `579bf53`. The client rejects CONNECT, SUBSCRIBE, UNSUBSCRIBE and PINGREQ from the broker on the first byte. Only the public codec needs to decode those commands.

Sending the [first group of eight chunks](measurements.md#when-the-browser-sends-a-burst) early adds 39 minified bytes and 22 gzip bytes to the basic browser application compared with `905c979`. The Node TCP application uses the same writer and adds 37 minified bytes and 20 gzip bytes. The checks for [Web Crypto](recipes/react-native.md#which-entries-work) add 118 minified bytes and 23 gzip bytes to the application with requests, and 56 and 25 to the one with SCRAM. The limits round each application up to the next 50 minified bytes and 25 gzip bytes.

The basic browser client omits the encoders for CONNACK, SUBACK, UNSUBACK and PINGRESP. This saves 1,939 minified bytes and 347 gzip bytes. With enhanced authentication the client still uses the last three to measure queued packets while it verifies the broker proof. The public codec can encode every packet. Its separate entry points into the shared encoder cost 191 minified bytes and 93 gzip bytes.

The client writes a QoS 0 PUBLISH without options straight into its frame. A loop encodes a text payload of up to 64 UTF-16 code units, and an acknowledgment without properties leaves in one piece. A QoS 0 publish of a 16-character text takes about 40% fewer instructions in return. This adds 594 minified bytes and 392 gzip bytes to the basic browser application compared with `df83d39`, and 593 and 393 to the Node TCP application. The public codec adds 254 minified bytes and 71 gzip bytes, mainly because it reads the properties of an acknowledgment once, rejects a packet whose command changes between two reads and rejects a property list that is neither null nor iterable. Each limit is again the size rounded up to the next 50 minified bytes and 25 gzip bytes.

| Application | Minified bytes | Gzip bytes |
| --- | ---: | ---: |
| Browser | 105,434 | 31,788 |
| Browser with parallel delivery | 107,049 | 32,248 |
| Browser with batches | 108,421 | 32,674 |
| Browser with requests | 116,764 | 35,422 |
| Browser with SCRAM | 113,458 | 34,667 |
| Browser with authentication | 110,288 | 33,329 |
| Reconnecting browser | 113,844 | 34,470 |
| Codec | 26,861 | 8,052 |
| Node TCP | 104,934 | 31,881 |

[Outbound Topic Aliases](outbound-topic-aliases.md) are off by default, but every client includes the code that assigns them, because the option is read at run time. Against `1001f21` the alias table, the send functions that use it on the packet path and on the direct QoS 0 path, and the encoders that write a PUBLISH with an alias in one pass add 1,518 to 1,522 minified bytes and 383 to 444 gzip bytes to each client application. The direct QoS 0 path with aliases takes about 905 minified and 205 gzip bytes of this. The codec application does not change. The limits rise to the next 50 minified bytes and the next 25 gzip bytes above the new sizes:

| Application | Minified bytes on `1001f21` | Minified bytes with outbound aliases | Gzip bytes on `1001f21` | Gzip bytes with outbound aliases | New limits |
| --- | ---: | ---: | ---: | ---: | ---: |
| Browser | 105,434 | 106,953 | 31,788 | 32,176 | 107,000 and 32,200 |
| Browser with parallel delivery | 107,049 | 108,571 | 32,248 | 32,634 | 108,600 and 32,650 |
| Browser with batches | 108,421 | 109,942 | 32,674 | 33,057 | 109,950 and 33,075 |
| Browser with requests | 116,764 | 118,282 | 35,422 | 35,866 | 118,300 and 35,875 |
| Browser with SCRAM | 113,458 | 114,978 | 34,667 | 35,060 | 115,000 and 35,075 |
| Browser with authentication | 110,288 | 111,808 | 33,329 | 33,718 | 111,850 and 33,725 |
| Reconnecting browser | 113,844 | 115,366 | 34,470 | 34,899 | 115,400 and 34,900 |
| Node TCP | 104,934 | 106,454 | 31,881 | 32,286 | 106,500 and 32,300 |

`subscribeMany` adds 328 to 336 minified bytes and 140 to 161 gzip bytes to each client application compared with `ad3b7a9`, also to an application that does not import it. That is the code in the client that sends several filters in one SUBSCRIBE and counts each filter of a pending exchange. The function itself and the outcomes it builds stay out of an application that does not import it. Importing it added 1,374 minified bytes and 379 gzip bytes to the basic browser application in a separate build with the same settings. An earlier version, in which each session object had the method, added 1,358 minified bytes and 410 to 437 gzip bytes to each client application. The limits rise to the next 50 minified bytes and the next 25 gzip bytes above the new sizes:

| Application | Minified bytes on `ad3b7a9` | Minified bytes with `subscribeMany` | Gzip bytes on `ad3b7a9` | Gzip bytes with `subscribeMany` | New limits |
| --- | ---: | ---: | ---: | ---: | ---: |
| Browser | 106,953 | 107,286 | 32,176 | 32,323 | 107,300 and 32,325 |
| Browser with parallel delivery | 108,571 | 108,906 | 32,634 | 32,785 | 108,950 and 32,800 |
| Browser with batches | 109,942 | 110,278 | 33,057 | 33,209 | 110,300 and 33,225 |
| Browser with requests | 118,282 | 118,610 | 35,866 | 36,027 | 118,650 and 36,050 |
| Browser with SCRAM | 114,978 | 115,311 | 35,060 | 35,204 | 115,350 and 35,225 |
| Browser with authentication | 111,808 | 112,139 | 33,718 | 33,858 | 112,150 and 33,875 |
| Reconnecting browser | 115,366 | 115,694 | 34,899 | 35,050 | 115,700 and 35,075 |
| Node TCP | 106,454 | 106,789 | 32,286 | 32,426 | 106,800 and 32,450 |

The rejection of a publication that finds no place names the full limit and tells the caller about `wait: true`. This adds 342 to 346 minified bytes and 108 to 134 gzip bytes to each client application compared with `3398c8a`. The limits rise to the next 50 minified bytes and the next 25 gzip bytes above the new sizes:

| Application | Minified bytes on `3398c8a` | Minified bytes with the limit names | Gzip bytes on `3398c8a` | Gzip bytes with the limit names | New limits |
| --- | ---: | ---: | ---: | ---: | ---: |
| Browser | 107,286 | 107,631 | 32,323 | 32,442 | 107,650 and 32,450 |
| Browser with parallel delivery | 108,906 | 109,248 | 32,785 | 32,917 | 109,250 and 32,925 |
| Browser with batches | 110,278 | 110,620 | 33,209 | 33,343 | 110,650 and 33,350 |
| Browser with requests | 118,610 | 118,954 | 36,026 | 36,136 | 119,000 and 36,150 |
| Browser with SCRAM | 115,311 | 115,655 | 35,204 | 35,330 | 115,700 and 35,350 |
| Browser with authentication | 112,139 | 112,485 | 33,858 | 33,981 | 112,500 and 34,000 |
| Reconnecting browser | 115,693 | 116,037 | 35,049 | 35,170 | 116,050 and 35,175 |
| Node TCP | 106,789 | 107,135 | 32,426 | 32,534 | 107,150 and 32,550 |

The [check for unknown option names](options.md) adds 1,174 to 1,531 minified bytes and 388 to 512 gzip bytes to each client application compared with `80b06be`. Most of it is the list of option names, because the names of a type do not exist at run time. The codec grows by the text of one error. The limits rise to the next 50 minified bytes and the next 25 gzip bytes above the new sizes:

| Application | Minified bytes on `80b06be` | Minified bytes with the check | Gzip bytes on `80b06be` | Gzip bytes with the check | New limits |
| --- | ---: | ---: | ---: | ---: | ---: |
| Browser | 107,631 | 108,807 | 32,442 | 32,837 | 108,850 and 32,850 |
| Browser with parallel delivery | 109,248 | 110,422 | 32,917 | 33,305 | 110,450 and 33,325 |
| Browser with batches | 110,620 | 111,826 | 33,343 | 33,758 | 111,850 and 33,775 |
| Browser with requests | 118,954 | 120,485 | 36,136 | 36,648 | 120,500 and 36,650 |
| Browser with SCRAM | 115,655 | 116,895 | 35,330 | 35,735 | 116,900 and 35,750 |
| Browser with authentication | 112,485 | 113,705 | 33,981 | 34,377 | 113,750 and 34,400 |
| Reconnecting browser | 116,037 | 117,413 | 35,170 | 35,624 | 117,450 and 35,625 |
| Codec | 26,861 | 26,910 | 8,052 | 8,089 | 26,950 and 8,100 |
| Node TCP | 107,135 | 108,479 | 32,534 | 33,005 | 108,500 and 33,025 |

Numbering [subscription commands by their writes](https://github.com/dvkam/mqtt/issues/376) adds 266 to 272 minified bytes and 72 to 87 gzip bytes to each client application compared with `4e70c4f`. The codec application does not change. The limits rise to the next 50 minified bytes and the next 25 gzip bytes above the new sizes:

| Application | Minified bytes on `4e70c4f` | Minified bytes with the new order | Gzip bytes on `4e70c4f` | Gzip bytes with the new order | New limits |
| --- | ---: | ---: | ---: | ---: | ---: |
| Browser | 108,807 | 109,074 | 32,837 | 32,924 | 109,100 and 32,925 |
| Browser with parallel delivery | 110,422 | 110,692 | 33,305 | 33,378 | 110,700 and 33,400 |
| Browser with batches | 111,826 | 112,096 | 33,758 | 33,833 | 112,100 and 33,850 |
| Browser with requests | 120,485 | 120,756 | 36,648 | 36,723 | 120,800 and 36,725 |
| Browser with SCRAM | 116,895 | 117,167 | 35,735 | 35,813 | 117,200 and 35,825 |
| Browser with authentication | 113,705 | 113,974 | 34,377 | 34,455 | 114,000 and 34,475 |
| Reconnecting browser | 117,413 | 117,681 | 35,624 | 35,696 | 117,700 and 35,700 |
| Node TCP | 108,479 | 108,745 | 33,005 | 33,087 | 108,750 and 33,100 |

In a separate build, an application that re-exports `createTransportClient` from `durable-mqtt/portable` took 107,513 minified bytes and 30,527 gzip bytes. Re-exporting [`withJoinedWrites`](byte-transport.md#join-writes) alongside it added 1,434 minified bytes and 512 gzip bytes. The nine applications above omit the helper.

For comparison, MQTT.js 5.18.1 took **337,514 minified bytes and 99,959 gzip bytes** in a separate browser build with the same settings. Vite resolved its default import to the published `dist/mqtt.esm.js`, which includes automatic reconnection. CI skips this comparison. The application used the following code.

```js
import mqtt from 'mqtt';
export const open = (url, clientId) => mqtt.connect(url, { clientId, protocolVersion: 5 });
```

## Reproduce the check

Use the Node version in [`.node-version`](../.node-version) and the frozen lockfile. The baseline used Node 26.13.0, Vite 8.3.8 and Rolldown 1.2.19. Vite 8.4.6 with Rolldown 1.6.0 makes the three client applications 266 to 281 minified bytes smaller and the codec application 134 bytes smaller. Vite builds ES2022 modules with Oxc minification. Node compresses each module with gzip level 9.

```sh
pnpm install --frozen-lockfile
pnpm build
work=$(mktemp -d)
printf '{"private":true,"type":"module"}\n' > "$work/package.json"
pnpm pack --pack-destination "$work"
npm install --prefix "$work" --ignore-scripts --no-audit --no-fund "$work"/*.tgz
node test/packed/bundle-size.ts "$work"
```

The initial limits allow about 3% growth. To raise a limit, change the affected entry's `minifiedLimit` or `gzipLimit` in [the size check](../test/packed/bundle-size.ts). The pull request must give the old and new sizes and explain why the application needs the extra bytes.
