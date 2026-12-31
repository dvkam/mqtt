// Expose the Node entry's names so that a named import reaches the same error as a bare import.
function wrongEntry(): never {
  throw new Error('Import "durable-mqtt/browser" in browser code');
}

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
