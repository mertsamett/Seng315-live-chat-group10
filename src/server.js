'use strict';

// Application entry point: starts the three layers in order.
//   1. Data layer      - connect to PostgreSQL, run migrations, seed demo data
//   2. Messaging layer - connect to Redis, start the consumer group worker
//   3. API layer       - start the HTTP server (REST API + UI)
const config = require('./config/env');
const data = require('./data');
const messaging = require('./messaging');
const { createApp } = require('./api/app');

async function start() {
  const { applied, seeded } = await data.initDataLayer({ seed: config.seedDemoData });
  console.log(`[data] connected; migrations applied: ${applied.join(', ') || 'none'}${seeded ? '; demo data inserted' : ''}`);

  await messaging.connectRedis();
  const consumer = new messaging.MessageConsumer({
    // The consumer stores each stream entry through the Data layer.
    handler: async (msg) => {
      await data.messageRepository.saveMessageFromStream(msg);
      return data.messageRepository.findMessageByStreamId(msg.streamId);
    },
  });
  await consumer.start();

  const server = createApp().listen(config.port, () => {
    console.log(`[api] listening on http://localhost:${config.port}`);
  });

  const shutdown = async (signal) => {
    console.log(`[app] ${signal} received, shutting down`);
    server.close();
    await consumer.stop();
    await messaging.disconnectRedis();
    await data.sequelize.close();
    process.exit(0);
  };
  process.on('SIGTERM', () => shutdown('SIGTERM'));
  process.on('SIGINT', () => shutdown('SIGINT'));
}

start().catch((err) => {
  console.error('[app] failed to start:', err.message);
  process.exit(1);
});
