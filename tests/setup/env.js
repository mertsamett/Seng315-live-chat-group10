'use strict';

// Test configuration: separate database, separate Redis database (index 1)
// and short timeouts so retry / reclaim scenarios finish quickly.
process.env.NODE_ENV = 'test';
process.env.DATABASE_URL = process.env.TEST_DATABASE_URL || 'postgres://postgres:postgres@localhost:5432/livechat_test';
process.env.REDIS_URL = process.env.TEST_REDIS_URL || 'redis://localhost:6379/1';
process.env.STREAM_MESSAGES = 'test:chat:messages';
process.env.STREAM_DEAD_LETTER = 'test:chat:messages:dead';
process.env.STREAM_FAILED_INDEX = 'test:chat:messages:failed';
process.env.STREAM_GROUP = 'test-persisters';
process.env.STREAM_CONSUMER = 'test-consumer';
process.env.STREAM_BLOCK_MS = '200';
process.env.STREAM_RECLAIM_IDLE_MS = '400';
process.env.STREAM_MAX_DELIVERIES = '3';
process.env.SEED_DEMO_DATA = 'false';
