'use strict';

// Data layer - data access for users.
const { User } = require('../models');

async function createUser({ username, displayName }) {
  const user = await User.create({ username, displayName });
  return user.toJSON();
}

async function listUsers() {
  return User.findAll({ order: [['username', 'ASC']], raw: true });
}

async function findUserById(id) {
  return User.findByPk(id, { raw: true });
}

async function findUserByUsername(username) {
  return User.findOne({ where: { username }, raw: true });
}

module.exports = { createUser, listUsers, findUserById, findUserByUsername };
