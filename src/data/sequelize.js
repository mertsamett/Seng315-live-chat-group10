'use strict';

// Data layer - database connection.
// Creates the single Sequelize instance that every model and repository uses.
const { Sequelize } = require('sequelize');
const config = require('../config/env');

const sequelize = new Sequelize(config.databaseUrl, {
  dialect: 'postgres',
  logging: false,
  dialectOptions: config.databaseSsl
    ? { ssl: { require: true, rejectUnauthorized: false } }
    : {},
  pool: { max: 5, min: 0, idle: 10000, acquire: 30000 },
  define: {
    underscored: true, // snake_case column names in PostgreSQL
    timestamps: true,
  },
});

async function connectDatabase() {
  await sequelize.authenticate();
}

module.exports = { sequelize, connectDatabase };
