'use strict';

// Demo helper for the presentation: writes an entry for a room that does not exist
// directly into the Redis Stream. The running consumer cannot store it (foreign key
// error), so it moves the entry to the dead-letter stream.
// Usage:  npm run demo:dead-letter      (REDIS_URL must point to the same Redis as the app)
const config = require('../src/config/env');
const { connectRedis, disconnectRedis } = require('../src/messaging');

(async () => {
  const { commandClient } = await connectRedis();
  const id = await commandClient.xAdd(config.streams.messages, '*', {
    type: 'chat.message',
    roomId: '999999',
    userId: '1',
    content: 'This message points to a room that does not exist',
    sentAt: new Date().toISOString(),
  });
  console.log(`[demo] wrote entry ${id} for room 999999 to "${config.streams.messages}"`);
  console.log('[demo] check GET /api/stream/info -> deadLetter.length should increase');
  await disconnectRedis();
})().catch((err) => {
  console.error('[demo] failed:', err.message);
  process.exit(1);
});
