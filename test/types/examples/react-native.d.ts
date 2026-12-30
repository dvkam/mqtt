// The parts of the packages of an application that the React Native guide uses. Their own types would bring React Native
// into this repository as a dependency.
declare module 'react-native' {
  export const AppState: {
    addEventListener(
      type: 'change',
      listener: (state: 'active' | 'background' | 'inactive' | 'unknown' | 'extension') => void,
    ): {
      remove(): void;
    };
  };
}

declare module 'react-native-tcp-socket' {
  interface Socket {
    readonly pending: boolean;
    on(event: 'data', listener: (data: import('durable-mqtt').ReadonlyBytes | string) => void): this;
    on(event: 'error', listener: (error: Readonly<Error>) => void): this;
    on(event: 'connect' | 'close', listener: () => void): this;
    setNoDelay(noDelay?: boolean): this;
    write(bytes: import('durable-mqtt').ReadonlyBytes, encoding?: undefined, callback?: (error?: Readonly<Error>) => void): boolean;
    end(): this;
    destroy(): this;
  }
  const TcpSocket: {
    createConnection(
      options: { readonly host: string; readonly port: number; readonly connectTimeout?: number },
      connected: () => void,
    ): Socket;
  };
  export default TcpSocket;
}

// The first example of the guide, which the second one imports.
declare module '*/tcpTransport' {
  export function tcpTransport(host: string, port: number): import('durable-mqtt').ByteTransport;
}
