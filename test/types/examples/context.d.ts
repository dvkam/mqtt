// What an example in the guides may use without declaring it: a connected session and functions of the application.
// Everything else has to be imported in the example, as in the reader's own file.
type Session = import('mqtt/portable').ClientSession;
type Bytes = import('mqtt/portable').ReadonlyBytes;

declare const session: Session;
declare const client: Session;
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
