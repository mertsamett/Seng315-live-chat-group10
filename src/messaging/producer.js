'use strict';

// Messaging layer - producer.
// Appends a chat message to the Redis Stream with XADD and returns the entry id.
// The API answers 202 Accepted right after this call; storing the message in
// PostgreSQL happens asynchronously in the consumer.
const config = require('../config/env');
const { getCommandClient, isRedisReady } = require('./redisClient');

class MessagingUnavailableError extends Error {
  constructor() {
    super('Messaging service (Redis) is not available');
    this.name = 'MessagingUnavailableError';
  }
}

async function publishChatMessage({ roomId, userId, content, replyToId = null }) {
  if (!isRedisReady()) throw new MessagingUnavailableError();

  const fields = {
    type: 'chat.message',
    roomId: String(roomId),
    userId: String(userId),
    content,
    sentAt: new Date().toISOString(),
  };
  // Stream fields are strings; the field is left out for a normal message.
  if (replyToId) fields.replyToId = String(replyToId);

  // '*' lets Redis generate a time-based id such as "1764763200000-0".
  // MAXLEN ~ keeps the stream from growing forever; stored messages live in PostgreSQL.
  const streamId = await getCommandClient().xAdd(config.streams.messages, '*', fields, {
    TRIM: { strategy: 'MAXLEN', strategyModifier: '~', threshold: config.streams.maxLength },
  });

  return { streamId, sentAt: fields.sentAt };
}

module.exports = { publishChatMessage, MessagingUnavailableError };
