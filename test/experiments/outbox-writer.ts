import { appendFileSync } from 'node:fs';
import { openOutbox } from '../../src/outbox.js';
import { killWriter } from './session-file-loader.js';

const path = process.argv[2];
if (path === undefined) throw new Error('Missing path');
const cut = process.env['CUT'];
const box = await openOutbox(path, {
  onResults(results) {
    appendFileSync(path + '.effects', results.map(({ id }) => id).join(','));
    if (cut === 'effect') killWriter();
  },
});
if (cut === 'full') {
  await box.add('reading', 'kept', { id: 'a' });
  try {
    await box.add('reading', new Uint8Array(512 * 1024), { id: 'b' });
    throw new Error('Unexpected successful add');
  } catch (error) {
    if (!(error instanceof Error && 'code' in error && error.code === 'ERR_MQTT_SESSION_STORE')) throw error;
  }
  await box.close();
} else {
  const delayed = cut?.endsWith('-2') === true;
  const adding = Promise.all(
    (delayed ? ['a'] : ['a', 'b']).map(async (id) => box.add('reading', 'payload', { id, messageExpiryInterval: delayed ? 2 : 0 })),
  );
  if (cut === 'staged') killWriter();
  await adding;
  // The worker and the callback keep this process alive until the fault hook kills it.
}
