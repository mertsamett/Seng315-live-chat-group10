'use strict';

// Central configuration. Every value can be overridden with an environment variable
// so the same code runs locally, in tests and on Render.
require('dotenv').config();

const env = process.env.NODE_ENV || 'development';

const config = {
  env,
  port: Number(process.env.PORT) || 3000,

  // Data layer (PostgreSQL through Sequelize)
  databaseUrl:
    process.env.DATABASE_URL ||
    (env === 'test'
      ? 'postgres://postgres:postgres@localhost:5432/livechat_test'
      : 'postgres://postgres:postgres@localhost:5432/livechat'),
  databaseSsl: process.env.DATABASE_SSL === 'true',

  // Messaging layer (Redis Streams)
  redisUrl: process.env.REDIS_URL || 'redis://localhost:6379',
  streams: {
    messages: process.env.STREAM_MESSAGES || 'chat:messages',
    // hash: original stream id -> reason, for entries that ended in the dead-letter stream
    failedIndex: process.env.STREAM_FAILED_INDEX || `${process.env.STREAM_MESSAGES || 'chat:messages'}:failed`,
    deadLetter: process.env.STREAM_DEAD_LETTER || 'chat:messages:dead',
    group: process.env.STREAM_GROUP || 'message-persisters',
    consumer: process.env.STREAM_CONSUMER || `consumer-${process.pid}`,
    blockMs: Number(process.env.STREAM_BLOCK_MS) || 5000,
    batchSize: Number(process.env.STREAM_BATCH_SIZE) || 10,
    maxDeliveries: Number(process.env.STREAM_MAX_DELIVERIES) || 3,
    reclaimIdleMs: Number(process.env.STREAM_RECLAIM_IDLE_MS) || 10000,
    maxLength: Number(process.env.STREAM_MAX_LENGTH) || 10000,
  },

  // Application rules
  message: {
    maxLength: 1000,
  },
  seedDemoData: process.env.SEED_DEMO_DATA !== 'false',
};

module.exports = config;
