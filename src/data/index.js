'use strict';

// Public interface of the Data layer. Other layers only import from here.
const { sequelize, connectDatabase } = require('./sequelize');
const { runMigrations } = require('./migrate');
const { seedDemoData } = require('./seed');
const userRepository = require('./repositories/userRepository');
const roomRepository = require('./repositories/roomRepository');
const messageRepository = require('./repositories/messageRepository');

async function initDataLayer({ seed = false } = {}) {
  await connectDatabase();
  const applied = await runMigrations();
  const seeded = seed ? await seedDemoData() : false;
  return { applied: applied.map((m) => m.name), seeded };
}

async function checkDatabase() {
  try {
    await sequelize.query('SELECT 1');
    return true;
  } catch {
    return false;
  }
}

module.exports = {
  sequelize,
  initDataLayer,
  checkDatabase,
  userRepository,
  roomRepository,
  messageRepository,
};
