import type { MessageHandler } from './session.js';

/** The handlers that `batch` made. `limitFailures` refuses them, because one error there stands for many messages. */
export const batchHandlers = new WeakSet<MessageHandler<never>>();
