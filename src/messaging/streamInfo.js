'use strict';

// Messaging layer - read-only view of the streams, used by GET /api/stream/info
// to show in the demo that entries are written, consumed and acknowledged.
const config = require('../config/env');
const { getCommandClient } = require('./redisClient');

async function getStreamInfo({ recent = 5 } = {}) {
  const redis = getCommandClient();
  const { messages, deadLetter, group } = config.streams;

  const [length, deadLetterLength, groups, recentEntries, recentDead] = await Promise.all([
    redis.xLen(messages),
    redis.xLen(deadLetter),
    redis.xInfoGroups(messages).catch(() => []),
    redis.xRevRange(messages, '+', '-', { COUNT: recent }),
    redis.xRevRange(deadLetter, '+', '-', { COUNT: recent }),
  ]);

  const groupInfo = groups.find((g) => g.name === group) || null;

  return {
    stream: messages,
    length,
    consumerGroup: groupInfo
      ? {
          name: groupInfo.name,
          consumers: groupInfo.consumers,
          pending: groupInfo.pending,
          lastDeliveredId: groupInfo.lastDeliveredId,
        }
      : null,
    // Only ids and metadata: message texts are not exposed by this monitoring endpoint.
    recentEntries: recentEntries.map((e) => ({
      id: e.id, roomId: Number(e.message.roomId), userId: Number(e.message.userId), sentAt: e.message.sentAt,
    })),
    deadLetter: {
      stream: deadLetter,
      length: deadLetterLength,
      recentEntries: recentDead.map((e) => ({
        id: e.id, originalId: e.message.originalId, error: e.message.error, failedAt: e.message.failedAt,
      })),
    },
  };
}

module.exports = { getStreamInfo };
