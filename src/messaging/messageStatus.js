'use strict';

// Messaging layer - where is a sent message in the asynchronous flow?
// Used by GET /api/messages/:streamId when the message is not (or no longer) in PostgreSQL.
//
//   failed    -> the entry was moved to the dead-letter stream (reason recorded)
//   queued    -> the entry is in the stream and not processed yet
//                (not delivered to the group yet, or delivered and still pending)
//   processed -> delivered and acknowledged, but no row exists (e.g. the room was deleted)
//   unknown   -> no such entry in the stream
const config = require('../config/env');
const { getCommandClient } = require('./redisClient');

// Compares two stream ids ("<ms>-<seq>"); returns -1, 0 or 1.
function compareStreamIds(a, b) {
  const [am, as] = a.split('-').map(BigInt);
  const [bm, bs] = b.split('-').map(BigInt);
  if (am !== bm) return am > bm ? 1 : -1;
  if (as !== bs) return as > bs ? 1 : -1;
  return 0;
}

async function getDeliveryState(streamId, streamConfig = config.streams) {
  const redis = getCommandClient();
  const { messages, group, failedIndex } = streamConfig;

  const failed = await redis.hGet(failedIndex, streamId);
  if (failed) {
    const { error, failedAt } = JSON.parse(failed);
    return { state: 'failed', error, failedAt };
  }

  const [entry] = await redis.xRange(messages, streamId, streamId);
  if (!entry) return { state: 'unknown' };

  const groups = await redis.xInfoGroups(messages).catch(() => []);
  const info = groups.find((g) => g.name === group);
  if (!info || compareStreamIds(streamId, info.lastDeliveredId) > 0) return { state: 'queued' };

  const pending = await redis.xPendingRange(messages, group, streamId, streamId, 1);
  if (pending.length) return { state: 'queued', deliveries: pending[0].deliveriesCounter };
  return { state: 'processed' };
}

module.exports = { getDeliveryState, compareStreamIds };
