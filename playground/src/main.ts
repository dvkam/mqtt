import {
  createPlayground,
  type PlaygroundApi,
  type PlaygroundLogEntry,
  type PlaygroundLogName,
  type PlaygroundMode,
  type PlaygroundQos,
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
const willTopic = element('will-topic', HTMLInputElement);
const connectButton = element('connect', HTMLButtonElement);
const stateText = element('state', HTMLParagraphElement);
const recoverButton = element('recover', HTMLButtonElement);
const snapshot = element('snapshot', HTMLPreElement);
const filter = element('filter', HTMLInputElement);
const subscribeQos = element('subscribe-qos', HTMLSelectElement);
const subscribeButton = element('subscribe', HTMLButtonElement);
const topic = element('topic', HTMLInputElement);
const payload = element('payload', HTMLInputElement);
const publishQos = element('publish-qos', HTMLSelectElement);
const retain = element('retain', HTMLInputElement);
const publishButton = element('publish', HTMLButtonElement);
const drain = element('drain', HTMLInputElement);
const sendWill = element('send-will', HTMLInputElement);
const disconnectButton = element('disconnect', HTMLButtonElement);
const dropButton = element('drop', HTMLButtonElement);
const retryButton = element('retry-now', HTMLButtonElement);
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
  return value === '1' ? 1 : 0;
}

function render(state: Readonly<PlaygroundState>): void {
  const focused = document.activeElement;
  const { fields, controls, status, recovery } = state;

  if (mode.value !== fields.mode) mode.value = fields.mode;
  if (url.value !== fields.url) url.value = fields.url;
  if (clientId.value !== fields.clientId) clientId.value = fields.clientId;
  if (username.value !== fields.username) username.value = fields.username;
  if (password.value !== fields.password) password.value = fields.password;
  if (willTopic.value !== fields.willTopic) willTopic.value = fields.willTopic;
  if (filter.value !== fields.filter) filter.value = fields.filter;
  const nextSubQos = String(fields.subscribeQos);
  if (subscribeQos.value !== nextSubQos) subscribeQos.value = nextSubQos;
  if (topic.value !== fields.topic) topic.value = fields.topic;
  if (payload.value !== fields.payload) payload.value = fields.payload;
  const nextPubQos = String(fields.publishQos);
  if (publishQos.value !== nextPubQos) publishQos.value = nextPubQos;
  if (retain.checked !== fields.retain) retain.checked = fields.retain;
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
  publishButton.disabled = controls.publishDisabled;
  disconnectButton.disabled = controls.disconnectDisabled;
  dropButton.disabled = controls.dropDisabled;
  retryButton.disabled = controls.retryNowDisabled;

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
willTopic.addEventListener('input', () => {
  playground.setWillTopic(willTopic.value);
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
publishButton.addEventListener('click', () => {
  void playground.publish();
});
disconnectButton.addEventListener('click', () => {
  void playground.disconnect();
});
retryButton.addEventListener('click', () => {
  playground.retryNow();
});
dropButton.addEventListener('click', () => {
  playground.drop();
});
