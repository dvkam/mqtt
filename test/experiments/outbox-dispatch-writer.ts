import { appendFileSync } from 'node:fs';
import { openOutbox } from '../../src/outbox.js';
import { createTransportClient } from '../../src/portableClient.js';
import { acknowledge, exchangeBroker } from './exchange-broker.js';
import { killWriter } from './session-file-loader.js';

const path = process.argv[2];
if (path === undefined) throw new Error('Missing outbox file');
const cut = process.env['CUT'];
const box = await openOutbox(path, {
  onResults(page) {
    appendFileSync(path + '.effects', page.map(({ id }) => id).join(','));
  },
});
const mode = process.env['OUTBOX_MODE'];
if (mode !== 'clear') {
  await Promise.all(
    ['a', 'b'].map(async (id) => (mode === 'retained' ? box.add('x', id, { id, retain: true }) : box.add('t/' + id, id, { id }))),
  );
}
const peer = exchangeBroker({
  immediate: true,
  answer(packet) {
    if (packet.cmd === 'publish') {
      appendFileSync(path + '.writes', packet.topic ?? '');
      if (cut === 'between') killWriter();
    }
    return acknowledge(packet);
  },
});
// Commit order is add, first CONNECT, session start, select, link, settlement, result selection and collection.
await createTransportClient(peer.transport, { sessionState: box, clientId: 'gateway', sessionExpiryInterval: 60 }).connect();
