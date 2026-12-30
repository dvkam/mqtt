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

declare module 'react-native-nitro-websockets' {
  export class NitroWebSocket {
    constructor(url: string, protocols?: string | readonly string[]);
    readonly readyState: 'CONNECTING' | 'OPEN' | 'CLOSING' | 'CLOSED';
    readonly protocol: string;
    readonly bufferedAmount: number;
    set onopen(listener: (() => void) | null);
    set onmessage(
      listener:
        | ((event: { readonly data: string; readonly isBinary: boolean; readonly binaryData?: Readonly<ArrayBuffer> }) => void)
        | null,
    );
    set onerror(listener: ((error: string) => void) | null);
    set onclose(listener: ((event: { readonly code: number; readonly reason: string }) => void) | null);
    send(data: string | Readonly<ArrayBuffer>): void;
    close(code?: number, reason?: string): void;
  }
}

// The first example of the guide, which the second one imports.
declare module '*/webSocketTransport' {
  export function webSocketTransport(url: string): import('durable-mqtt').ByteTransport;
}
