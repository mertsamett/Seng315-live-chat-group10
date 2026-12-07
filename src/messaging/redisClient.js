'use strict';

// Messaging layer - Redis connections.
// Two connections are used: one for normal commands (XADD, XACK, ...) and a
// separate one for the consumer, because XREADGROUP with BLOCK keeps its
// connection busy while it waits for new entries.
const { createClient } = require('redis');
const config = require('../config/env');

// Connection logs are hidden while the automated tests run.
const log = config.env === 'test' ? { log() {}, warn() {}, error() {} } : console;

let commandClient = null;
let consumerClient = null;

function buildClient(name) {
  const client = createClient({
    url: config.redisUrl,
    socket: {
      // Reconnect with a growing delay (max 5 s) instead of crashing the app.
      reconnectStrategy: (retries) => Math.min(retries * 200, 5000),
      connectTimeout: 10000,
    },
  });
  client.on('error', (err) => log.error(`[messaging] redis ${name} error: ${err.message}`));
  client.on('reconnecting', () => log.warn(`[messaging] redis ${name} reconnecting`));
  client.on('ready', () => log.log(`[messaging] redis ${name} connected`));
  return client;
}

async function connectRedis() {
  if (!commandClient) {
    commandClient = buildClient('commands');
    await commandClient.connect();
  }
  if (!consumerClient) {
    consumerClient = commandClient.duplicate();
    consumerClient.on('error', (err) => log.error(`[messaging] redis consumer error: ${err.message}`));
    await consumerClient.connect();
  }
  return { commandClient, consumerClient };
}

function getCommandClient() {
  return commandClient;
}

function getConsumerClient() {
  return consumerClient;
}

function isRedisReady() {
  return Boolean(commandClient && commandClient.isReady);
}

async function disconnectRedis() {
  const clients = [consumerClient, commandClient].filter(Boolean);
  consumerClient = null;
  commandClient = null;
  await Promise.all(clients.map((c) => c.quit().catch(() => c.disconnect())));
}

module.exports = {
  connectRedis,
  getCommandClient,
  getConsumerClient,
  isRedisReady,
  disconnectRedis,
};
