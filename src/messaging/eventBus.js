'use strict';

// Messaging layer - in-process event bus.
// After the consumer has stored a stream entry, it emits "message.persisted".
// The API layer listens to this event and pushes the message to browsers (SSE).
const { EventEmitter } = require('events');

const eventBus = new EventEmitter();
eventBus.setMaxListeners(1000); // one listener per open browser tab

const EVENTS = {
  MESSAGE_PERSISTED: 'message.persisted',
  MESSAGE_DEAD_LETTERED: 'message.dead_lettered',
};

module.exports = { eventBus, EVENTS };
