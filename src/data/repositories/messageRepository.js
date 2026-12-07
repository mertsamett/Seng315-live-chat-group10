'use strict';

// Data layer - data access for messages.
const { Op } = require('sequelize');
const { Message, User } = require('../models');

// Saves a message coming from the Redis Stream.
// findOrCreate on the unique streamId makes the operation idempotent:
// if the consumer receives the same stream entry twice, only one row exists.
async function saveMessageFromStream({ streamId, roomId, userId, content, sentAt }) {
  const [message, created] = await Message.findOrCreate({
    where: { streamId },
    defaults: { roomId, userId, content, sentAt },
  });
  return { message: message.toJSON(), created };
}

// Returns the newest messages of a room (oldest first for display).
// "before" is a message id used for paging back through older messages.
async function listMessages(roomId, { limit = 50, before } = {}) {
  const where = { roomId };
  if (before) where.id = { [Op.lt]: before };

  const rows = await Message.findAll({
    where,
    include: [{ model: User, as: 'author', attributes: ['id', 'username', 'displayName'] }],
    order: [['id', 'DESC']],
    limit,
  });
  return rows.map((m) => m.toJSON()).reverse();
}

async function findMessageByStreamId(streamId) {
  const message = await Message.findOne({
    where: { streamId },
    include: [{ model: User, as: 'author', attributes: ['id', 'username', 'displayName'] }],
  });
  return message ? message.toJSON() : null;
}

async function countMessages(roomId) {
  return Message.count({ where: roomId ? { roomId } : {} });
}

module.exports = { saveMessageFromStream, listMessages, findMessageByStreamId, countMessages };
