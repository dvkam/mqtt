// Values and functions of the application that an example in the guides may use without declaring them. Everything from
// the package has to be imported in the example. lint/docExamples.ts adds a session to an example without an import.
type Bytes = import('durable-mqtt/portable').ReadonlyBytes;

declare const signal: AbortSignal;
declare const payload: Uint8Array;
declare const token: string;
declare const trustedServers: ReadonlySet<string>;
declare const error: unknown;
declare function report(error: unknown): void;
declare function retryLater(): Promise<void>;
declare function run(message: { readonly topic: string }): Promise<void>;
declare function handle(message: { readonly topic: string; readonly payload: Bytes }): Promise<void>;
declare function store(message: { readonly topic: string; readonly payload: Bytes }): Promise<void>;
declare function saveOrder(topic: string, payload: Bytes): Promise<void>;
declare function saveReading(topic: string, payload: Bytes): Promise<void>;

declare module 'pino' {
  export function pino(options: { readonly level: string }): { debug(event: object): void };
}
