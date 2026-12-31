import {
  createPlayground,
  type PlaygroundApi,
  type PlaygroundLogEntry,
  type PlaygroundLogName,
  type PlaygroundMode,
  type PlaygroundQos,
  type PlaygroundRetainHandling,
  type PlaygroundState,
} from './api.ts';

declare global {
  interface Window {
    mqttPlayground?: PlaygroundApi;
  }
}

function element<Type extends HTMLElement>(id: string, type: new () => Type): Type {
  const found = document.getElementById(id);
  if (!(found instanceof type)) throw new Error('Missing #' + id);
  return found;
}

const mode = element('mode', HTMLSelectElement);
const url = element('url', HTMLInputElement);
const clientId = element('client-id', HTMLInputElement);
const username = element('username', HTMLInputElement);
const password = element('password', HTMLInputElement);
const scram = element('scram', HTMLInputElement);
const willTopic = element('will-topic', HTMLInputElement);
const keepAlive = element('keep-alive', HTMLInputElement);
const concurrency = element('concurrency', HTMLInputElement);
const receiveMaximum = element('receive-maximum', HTMLInputElement);
const connectButton = element('connect', HTMLButtonElement);
const stateText = element('state', HTMLParagraphElement);
const recoverButton = element('recover', HTMLButtonElement);
const snapshot = element('snapshot', HTMLPreElement);
const filter = element('filter', HTMLInputElement);
const subscribeQos = element('subscribe-qos', HTMLSelectElement);
const retainHandling = element('retain-handling', HTMLSelectElement);
const noLocal = element('no-local', HTMLInputElement);
const retainAsPublished = element('retain-as-published', HTMLInputElement);
const ownHandler = element('own-handler', HTMLInputElement);
const subscribeButton = element('subscribe', HTMLButtonElement);
const unsubscribeButton = element('unsubscribe', HTMLButtonElement);
const subscribeManyButton = element('subscribe-many', HTMLButtonElement);
const topic = element('topic', HTMLInputElement);
const payload = element('payload', HTMLInputElement);
const publishQos = element('publish-qos', HTMLSelectElement);
const retain = element('retain', HTMLInputElement);
const tag = element('tag', HTMLInputElement);
const copies = element('copies', HTMLInputElement);
const wait = element('wait', HTMLInputElement);
const publishButton = element('publish', HTMLButtonElement);
const requestButton = element('request', HTMLButtonElement);
const drain = element('drain', HTMLInputElement);
const sendWill = element('send-will', HTMLInputElement);
const disconnectButton = element('disconnect', HTMLButtonElement);
const reauthenticateButton = element('reauthenticate', HTMLButtonElement);
const dropButton = element('drop', HTMLButtonElement);
const retryButton = element('retry-now', HTMLButtonElement);
const statusButton = element('client-status', HTMLButtonElement);
const lists: Readonly<Record<PlaygroundLogName, HTMLOListElement>> = {
  reconnects: element('reconnects', HTMLOListElement),
  results: element('results', HTMLOListElement),
  messages: element('messages', HTMLOListElement),
  diagnostics: element('diagnostics', HTMLOListElement),
};

const newest: Partial<Record<PlaygroundLogName, PlaygroundLogEntry>> = {};

function readSessionStorage(key: string): string | null {
  return sessionStorage.getItem(key);
}

function writeSessionStorage(key: string, value: string | null): void {
  if (value === null) sessionStorage.removeItem(key);
  else sessionStorage.setItem(key, value);
}

function parseMode(value: string): PlaygroundMode {
  return value === 'broker' ? 'broker' : 'scripted';
}

function parseQos(value: string): PlaygroundQos {
  return value === '2' ? 2 : value === '1' ? 1 : 0;
}

function parseRetainHandling(value: string): PlaygroundRetainHandling {
  return value === '2' ? 2 : value === '1' ? 1 : 0;
}

/** The text for a number input. An empty or unfinished input reads as NaN. */
function numberText(value: number): string {
  return Number.isNaN(value) ? '' : String(value);
}

function render(state: Readonly<PlaygroundState>): void {
  const focused = document.activeElement;
  const { fields, controls, status, recovery } = state;

  if (mode.value !== fields.mode) mode.value = fields.mode;
  if (url.value !== fields.url) url.value = fields.url;
  if (clientId.value !== fields.clientId) clientId.value = fields.clientId;
  if (username.value !== fields.username) username.value = fields.username;
  if (password.value !== fields.password) password.value = fields.password;
  if (scram.checked !== fields.scram) scram.checked = fields.scram;
  if (willTopic.value !== fields.willTopic) willTopic.value = fields.willTopic;
  if (!Object.is(keepAlive.valueAsNumber, fields.keepAlive)) keepAlive.value = numberText(fields.keepAlive);
  if (!Object.is(concurrency.valueAsNumber, fields.concurrency)) concurrency.value = numberText(fields.concurrency);
  if (!Object.is(receiveMaximum.valueAsNumber, fields.receiveMaximum)) receiveMaximum.value = numberText(fields.receiveMaximum);
  if (filter.value !== fields.filter) filter.value = fields.filter;
  const nextSubQos = String(fields.subscribeQos);
  if (subscribeQos.value !== nextSubQos) subscribeQos.value = nextSubQos;
  const nextHandling = String(fields.retainHandling);
  if (retainHandling.value !== nextHandling) retainHandling.value = nextHandling;
  if (noLocal.checked !== fields.noLocal) noLocal.checked = fields.noLocal;
  if (retainAsPublished.checked !== fields.retainAsPublished) retainAsPublished.checked = fields.retainAsPublished;
  if (ownHandler.checked !== fields.ownHandler) ownHandler.checked = fields.ownHandler;
  if (topic.value !== fields.topic) topic.value = fields.topic;
  if (payload.value !== fields.payload) payload.value = fields.payload;
  const nextPubQos = String(fields.publishQos);
  if (publishQos.value !== nextPubQos) publishQos.value = nextPubQos;
  if (retain.checked !== fields.retain) retain.checked = fields.retain;
  if (tag.value !== fields.tag) tag.value = fields.tag;
  if (wait.checked !== fields.wait) wait.checked = fields.wait;
  if (!Object.is(copies.valueAsNumber, fields.copies)) copies.value = numberText(fields.copies);
  if (drain.checked !== fields.drain) drain.checked = fields.drain;
  if (sendWill.checked !== fields.sendWill) sendWill.checked = fields.sendWill;

  if (state.urlInvalid) {
    url.setAttribute('aria-invalid', 'true');
    url.setAttribute('aria-describedby', 'state');
  } else {
    url.removeAttribute('aria-invalid');
    url.removeAttribute('aria-describedby');
  }

  stateText.textContent = status.text;
  stateText.dataset.kind = status.kind;
  snapshot.textContent = state.snapshot === undefined ? 'No session' : JSON.stringify(state.snapshot, undefined, 2);

  url.disabled = controls.urlDisabled;
  connectButton.disabled = controls.connectDisabled;
  subscribeButton.disabled = controls.subscribeDisabled;
  unsubscribeButton.disabled = controls.subscribeDisabled;
  subscribeManyButton.disabled = controls.subscribeDisabled;
  publishButton.disabled = controls.publishDisabled;
  requestButton.disabled = controls.publishDisabled;
  disconnectButton.disabled = controls.disconnectDisabled;
  dropButton.disabled = controls.dropDisabled;
  reauthenticateButton.disabled = controls.dropDisabled;
  retryButton.disabled = controls.retryNowDisabled;
  statusButton.disabled = controls.clientStatusDisabled;

  const recoverWasFocused = focused === recoverButton;
  if (recovery === undefined) {
    recoverButton.hidden = true;
  } else {
    recoverButton.textContent = recovery.label;
    recoverButton.hidden = false;
  }

  // A browser drops the focus of a control that becomes disabled or hidden, so move focus to the control that undoes the state.
  if (focused instanceof HTMLButtonElement && focused.disabled)
    (state.connectionState === 'idle' ? connectButton : disconnectButton).focus();
  else if (recoverWasFocused && recoverButton.hidden) (connectButton.disabled ? disconnectButton : connectButton).focus();

  const logNames: readonly PlaygroundLogName[] = ['reconnects', 'results', 'messages', 'diagnostics'];
  for (const name of logNames) {
    const entries = state.logs[name];
    const previous = newest[name];
    const indexOfPrevious = previous === undefined ? -1 : entries.indexOf(previous);
    const added = indexOfPrevious === -1 ? entries.length : indexOfPrevious;
    if (added > 0) {
      // Prepend the oldest addition first so the newest entry ends up at the top.
      for (let index = added - 1; index >= 0; index--) {
        const entry = entries[index];
        if (entry === undefined) continue;
        const item = document.createElement('li');
        item.textContent = entry.text;
        item.dataset.kind = entry.kind;
        lists[name].prepend(item);
      }
      newest[name] = entries[0];
      const list = lists[name];
      while (list.childElementCount > entries.length) list.lastElementChild?.remove();
    }
  }
}

const playground = createPlayground({
  readStored: readSessionStorage,
  writeStored: writeSessionStorage,
  securePage: location.protocol === 'https:',
  onFocusUrl() {
    url.focus();
  },
});

window.mqttPlayground = playground;
playground.onStateChange(render);
render(playground.getState());

mode.addEventListener('change', () => {
  playground.setMode(parseMode(mode.value));
});
url.addEventListener('input', () => {
  playground.setUrl(url.value);
});
clientId.addEventListener('input', () => {
  playground.setClientId(clientId.value);
});
username.addEventListener('input', () => {
  playground.setUsername(username.value);
});
password.addEventListener('input', () => {
  playground.setPassword(password.value);
});
scram.addEventListener('change', () => {
  playground.setScram(scram.checked);
});
willTopic.addEventListener('input', () => {
  playground.setWillTopic(willTopic.value);
});
keepAlive.addEventListener('input', () => {
  playground.setKeepAlive(keepAlive.valueAsNumber);
});
concurrency.addEventListener('input', () => {
  playground.setConcurrency(concurrency.valueAsNumber);
});
receiveMaximum.addEventListener('input', () => {
  playground.setReceiveMaximum(receiveMaximum.valueAsNumber);
});
retainHandling.addEventListener('change', () => {
  playground.setRetainHandling(parseRetainHandling(retainHandling.value));
});
noLocal.addEventListener('change', () => {
  playground.setNoLocal(noLocal.checked);
});
retainAsPublished.addEventListener('change', () => {
  playground.setRetainAsPublished(retainAsPublished.checked);
});
ownHandler.addEventListener('change', () => {
  playground.setOwnHandler(ownHandler.checked);
});
filter.addEventListener('input', () => {
  playground.setFilter(filter.value);
});
subscribeQos.addEventListener('change', () => {
  playground.setSubscribeQos(parseQos(subscribeQos.value));
});
topic.addEventListener('input', () => {
  playground.setTopic(topic.value);
});
payload.addEventListener('input', () => {
  playground.setPayload(payload.value);
});
publishQos.addEventListener('change', () => {
  playground.setPublishQos(parseQos(publishQos.value));
});
retain.addEventListener('change', () => {
  playground.setRetain(retain.checked);
});
tag.addEventListener('input', () => {
  playground.setTag(tag.value);
});
wait.addEventListener('change', () => {
  playground.setWait(wait.checked);
});
copies.addEventListener('input', () => {
  playground.setCopies(copies.valueAsNumber);
});
drain.addEventListener('change', () => {
  playground.setDrain(drain.checked);
});
sendWill.addEventListener('change', () => {
  playground.setSendWill(sendWill.checked);
});

connectButton.addEventListener('click', () => {
  playground.connect();
});
recoverButton.addEventListener('click', () => {
  playground.recover();
});
subscribeButton.addEventListener('click', () => {
  void playground.subscribe();
});
subscribeManyButton.addEventListener('click', () => {
  void playground.subscribeMany();
});
unsubscribeButton.addEventListener('click', () => {
  void playground.unsubscribe();
});
publishButton.addEventListener('click', () => {
  void playground.publish();
});
requestButton.addEventListener('click', () => {
  void playground.request();
});
disconnectButton.addEventListener('click', () => {
  void playground.disconnect();
});
retryButton.addEventListener('click', () => {
  playground.retryNow();
});
statusButton.addEventListener('click', () => {
  playground.clientStatus();
});
reauthenticateButton.addEventListener('click', () => {
  void playground.reauthenticate();
});
dropButton.addEventListener('click', () => {
  playground.drop();
});
