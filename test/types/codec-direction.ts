import type { AuthPacket, BrokerPacket, ClientPacket, WirePacket } from '../../dist/codec.js';

type RequireTrue<Value extends true> = Value;
type Same<Left, Right> = [Left] extends [Right] ? ([Right] extends [Left] ? true : false) : false;

export type ClientPacketsEncode = RequireTrue<
  ClientPacket extends Parameters<typeof import('../../dist/codec.js').encodePacket>[0] ? true : false
>;
export type ClientCommandsArePinned = RequireTrue<
  Same<
    ClientPacket['cmd'],
    | 'auth'
    | 'connect'
    | 'subscribe'
    | 'unsubscribe'
    | 'publish'
    | 'puback'
    | 'pubrec'
    | 'pubrel'
    | 'pubcomp'
    | 'pingreq'
    | 'disconnect'
  >
>;
export type BrokerCommandsArePinned = RequireTrue<
  Same<
    BrokerPacket['cmd'],
    'auth' | 'connack' | 'publish' | 'puback' | 'pubrec' | 'pubrel' | 'pubcomp' | 'suback' | 'unsuback' | 'pingresp' | 'disconnect'
  >
>;
export type AuthCoversBothDirections = RequireTrue<Same<AuthPacket, Extract<BrokerPacket | ClientPacket, { cmd: 'auth' }>>>;
export type ClientAuthReasons = RequireTrue<Same<Extract<ClientPacket, { cmd: 'auth' }>['reasonCode'], 0x18 | 0x19>>;
export type BrokerAuthReasons = RequireTrue<Same<Extract<BrokerPacket, { cmd: 'auth' }>['reasonCode'], 0 | 0x18>>;
export type DirectionsCoverTheCodec = RequireTrue<Same<ClientPacket['cmd'] | BrokerPacket['cmd'], WirePacket['cmd']>>;
