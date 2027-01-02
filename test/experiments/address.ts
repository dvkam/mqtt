/** The fields of a peer that name its address. A client rejects the others, because they are not options. */
export function address(peer: Readonly<{ host: string; port: number }>): { host: string; port: number };
export function address(peer: Readonly<{ url: string }>): { url: string };
export function address(
  peer: Readonly<{ host: string; port: number }> | Readonly<{ url: string }>,
): { host: string; port: number } | { url: string } {
  return 'host' in peer ? { host: peer.host, port: peer.port } : { url: peer.url };
}
