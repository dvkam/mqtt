// Expose the Node entry's names so that a named import reaches the same error as a bare import.
function wrongEntry(): never {
  throw new Error('Import "durable-mqtt/browser" in browser code');
}

/** The Node entry does not work in browser code. Import `durable-mqtt/browser` there. */
const unavailable = wrongEntry();
export {
  unavailable as createTcpClient,
  unavailable as createTransportClient,
  unavailable as withJoinedWrites,
  unavailable as subscribeMany,
  unavailable as createSessionState,
  unavailable as createReconnectingClient,
  unavailable as MqttError,
  unavailable as isMqttError,
};
