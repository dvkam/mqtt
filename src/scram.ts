import { enhancedAuthentication, type Authentication, type AuthenticationExchange } from './auth.js';
import { AuthenticationFailure } from './authBinding.js';
import { MqttError } from './mqttError.js';
import type { ReadonlyBytes } from './util/bytes.js';
import { checkOptionNames } from './util/knownOptions.js';

/** The options of `scram`, which reads them once. */
export interface ScramOptions {
  /** The user name that the broker keeps the SCRAM credentials under. Printable ASCII. */
  readonly username: string;
  /** Printable ASCII. */
  readonly password: string;
  /** The hash that the broker uses for this user. Defaults to SHA-256, the method SCRAM-SHA-256. */
  readonly hash?: 'SHA-256' | 'SHA-512';
  /**
   * The lowest iteration count that the client accepts from the broker. A false broker could ask for a low one, which makes
   * the password cheap to guess from the answer. Defaults to 4,096, the least that RFC 7677 recommends.
   */
  readonly minIterations?: number;
  /** The highest iteration count that the client accepts. A false broker could keep the device busy. Defaults to 1,000,000. */
  readonly maxIterations?: number;
}

const encoder = new TextEncoder();
/** The output size of each hash in bits. */
const hashLengths: ReadonlyMap<string, number> = new Map([
  ['SHA-256', 256],
  ['SHA-512', 512],
]);
const base64 = '[A-Za-z0-9+/]+={0,2}';
// RFC 5802 section 7. A letter that the RFC defines cannot name an extension. One of them, m, announces an extension that
// the client has to know, and none exists yet.
const extensions = '(?:,[A-Zbdf-hj-loqt-uw-z]=[^,\\0]+)*';
// The RFC ends the characters of a nonce at 0x7e. EMQX 6.1.1 also sends 0x7f, in about one login of seven.
const serverFirst = new RegExp(
  `^r=(?<nonce>[\\x21-\\x2b\\x2d-\\x7f]+),s=(?<salt>${base64}),i=(?<count>[1-9][0-9]{0,9})${extensions}$`,
  'u',
);
const serverFinal = new RegExp(`^v=(?<signature>${base64})${extensions}$`, 'u');
// RFC 5802 section 2.2 wants SASLprep or the refusal of all other characters. SASLprep needs tables of Unicode 3.2.
const printableAscii = /^[\x20-\x7e]+$/u;

function invalid(message: string): MqttError {
  return new MqttError('ERR_MQTT_INVALID_ARGUMENT', message);
}

function malformed(): AuthenticationFailure {
  return new AuthenticationFailure('The broker sent a malformed SCRAM message');
}

function encodeBase64(bytes: ReadonlyBytes): string {
  return btoa(String.fromCharCode(...bytes));
}

/** RFC 5802 allows only the canonical form. */
function decodeBase64(text: string): Uint8Array<ArrayBuffer> {
  let binary = '';
  try {
    binary = atob(text);
  } catch {
    // The comparison below fails, because the text is not empty.
  }
  if (btoa(binary) !== text) throw malformed();
  return Uint8Array.from(binary, (character) => character.charCodeAt(0));
}

/** Read a message of the broker. It keeps every byte, because both sides sign the text as it was sent. */
function parse(
  expected: Readonly<RegExp>,
  data: ReadonlyBytes | undefined,
): { text: string; fields: Partial<Record<string, string>> } {
  let text = '';
  try {
    text = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(data && Uint8Array.from(data));
  } catch {
    // The empty text does not match.
  }
  const fields = expected.exec(text)?.groups;
  if (fields === undefined) throw malformed();
  return { text, fields };
}

function webCrypto(): SubtleCrypto {
  if (typeof crypto === 'undefined' || typeof crypto.subtle === 'undefined')
    throw invalid('SCRAM needs crypto.subtle. A browser has it only in a secure context, and React Native does not have it.');
  return crypto.subtle;
}

/** What PBKDF2 made of the password. The key cannot be exported. */
interface Salted {
  readonly salt: string;
  readonly iterations: number;
  readonly key: CryptoKey;
}

/**
 * Log in with SCRAM (RFC 5802 and RFC 7677) over MQTT 5 enhanced authentication. The password does not leave the client,
 * and the client checks that the broker knows the credentials too. Pass the result as `authentication` to any client factory.
 *
 * Throws `ERR_MQTT_INVALID_ARGUMENT` at once for an invalid option, and without `crypto.subtle`. A browser leaves it out of a
 * page without a secure context, and React Native does not have it.
 */
export function scram(options: ScramOptions): Authentication {
  const { username, password, hash = 'SHA-256', minIterations = 4096, maxIterations = 1_000_000, ...rest } = options;
  checkOptionNames(rest, 'scram');
  const length = hashLengths.get(hash);
  if (length === undefined) throw invalid('The SCRAM hash must be SHA-256 or SHA-512');
  for (const [name, value] of Object.entries({ username, password }))
    if (typeof value !== 'string' || !printableAscii.test(value))
      throw invalid(`The SCRAM ${name} must not be empty and must have printable ASCII characters only`);
  for (const limit of [minIterations, maxIterations])
    if (!Number.isInteger(limit) || limit < 1 || limit > 0xffff_ffff)
      throw invalid('The SCRAM iteration limits must be integers from 1 to 4294967295');
  if (minIterations > maxIterations) throw invalid('minIterations must not be above maxIterations');
  const subtle = webCrypto();

  // From the last successful login. A reconnect with the same salt and count then costs no key derivation.
  let cached: Salted | undefined;

  const derive = async (salt: string, iterations: number): Promise<Salted> => {
    if (cached?.salt === salt && cached.iterations === iterations) return cached;
    const bytes = decodeBase64(salt);
    // Erratum 2652 of RFC 5802.
    if (bytes.length < 2) throw malformed();
    const secret = await subtle.importKey('raw', encoder.encode(password), 'PBKDF2', false, ['deriveKey']);
    const derivation = { name: 'PBKDF2', hash, salt: bytes, iterations };
    // Without a length, Web Crypto takes the block size of the hash instead of its output size.
    const key = await subtle.deriveKey(derivation, secret, { name: 'HMAC', hash, length }, false, ['sign']);
    return { salt, iterations, key };
  };

  const begin = (): AuthenticationExchange => {
    const clientNonce = encodeBase64(crypto.getRandomValues(new Uint8Array(18)));
    const first = `n=${username.replaceAll('=', '=3D').replaceAll(',', '=2C')},r=${clientNonce}`;
    let expected: { readonly salted: Salted; readonly key: CryptoKey; readonly message: Uint8Array<ArrayBuffer> } | undefined;
    let answered = false;
    return {
      // The n says that this client does not support channel binding.
      initial: { authenticationData: encoder.encode('n,,' + first) },
      async challenge({ authenticationData }) {
        if (answered) throw new AuthenticationFailure('The broker sent a second SCRAM challenge');
        answered = true;
        const { text, fields } = parse(serverFirst, authenticationData);
        const { nonce = '', salt = '', count = '' } = fields;
        if (nonce.length <= clientNonce.length || !nonce.startsWith(clientNonce)) throw malformed();
        const iterations = Number(count);
        if (iterations < minIterations || iterations > maxIterations)
          throw new AuthenticationFailure(`The broker asked for ${count} SCRAM iterations, which is outside the limits`);
        const salted = await derive(salt, iterations);
        // The value of c is base64 for the start of the first message, "n,,".
        const final = `c=biws,r=${nonce}`;
        const message = encoder.encode(`${first},${text},${final}`);
        const algorithm = { name: 'HMAC', hash };
        const clientKey = await subtle.sign('HMAC', salted.key, encoder.encode('Client Key'));
        const serverKey = await subtle.sign('HMAC', salted.key, encoder.encode('Server Key'));
        const storedKey = await subtle.importKey('raw', await subtle.digest(hash, clientKey), algorithm, false, ['sign']);
        const signature = new Uint8Array(await subtle.sign('HMAC', storedKey, message));
        expected = { salted, message, key: await subtle.importKey('raw', serverKey, algorithm, false, ['verify']) };
        const proof = new Uint8Array(clientKey).map((byte, index) => byte ^ (signature[index] ?? 0));
        return { authenticationData: encoder.encode(`${final},p=${encodeBase64(proof)}`) };
      },
      async verify({ authenticationData }) {
        const { signature = '' } = parse(serverFinal, authenticationData).fields;
        if (expected === undefined || !(await subtle.verify('HMAC', expected.key, decodeBase64(signature), expected.message)))
          throw new AuthenticationFailure('The broker did not prove that it knows the SCRAM credentials');
        cached = expected.salted;
      },
    };
  };

  return enhancedAuthentication({ method: 'SCRAM-' + hash, start: begin });
}
