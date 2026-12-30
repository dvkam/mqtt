import mqtt = require('durable-mqtt');
import portable = require('durable-mqtt/portable');

const options = { host: 'localhost', clientId: 'commonjs' };
export const tcp: mqtt.ClientFactory<Buffer> = mqtt.createTcpClient(options);
declare const transport: portable.ByteTransport;
export const custom: portable.ClientFactory = portable.createTransportClient(transport, options);

// @ts-expect-error A transport factory needs a transport and options.
portable.createTransportClient();
