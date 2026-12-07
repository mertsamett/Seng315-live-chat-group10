'use strict';

const { sequelize, initDataLayer } = require('../src/data');
const { revertAllMigrations } = require('../src/data/migrate');
const { connectRedis } = require('../src/messaging');

// Fresh schema for every test file.
async function resetDatabase() {
  await sequelize.authenticate();
  await revertAllMigrations();
  await initDataLayer();
}

// Empty Redis test database (index 1 only).
async function resetRedis() {
  const { commandClient } = await connectRedis();
  await commandClient.flushDb();
  return commandClient;
}

// Polls until check() returns a truthy value or the timeout expires.
async function waitFor(check, { timeout = 5000, interval = 100 } = {}) {
  const end = Date.now() + timeout;
  for (;;) {
    const value = await check();
    if (value) return value;
    if (Date.now() > end) throw new Error('waitFor: condition not met in time');
    await new Promise((resolve) => setTimeout(resolve, interval));
  }
}

const silentLog = { log: () => {}, warn: () => {}, error: () => {} };

module.exports = { resetDatabase, resetRedis, waitFor, silentLog };
