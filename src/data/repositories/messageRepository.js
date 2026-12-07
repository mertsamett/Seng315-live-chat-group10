'use strict';

// Data layer - data access for messages.
const { Op } = require('sequelize');
const { Message, User } = require('../models');

// Include options are built fresh for every query: Sequelize changes the
// objects it receives, so one object must not be used twice in the same tree.
const author = () => ({ model: User, as: 'author', attributes: ['id', 'username', 'displayName'] });
// The message being answered, with its author, so the UI can show a short quote.
const replyTo = () => ({
  model: Message,
  as: 'replyTo',
  attributes: ['id', 'userId', 'content', 'streamId'],
  include: [author()],
});

// Saves a message coming from the Redis Stream.
// findOrCreate on the unique streamId makes the operation idempotent:
// if the consumer receives the same stream entry twice, only one row exists.
async function saveMessageFromStream({ streamId, roomId, userId, content, sentAt, replyToId = null }) {
  const [message, created] = await Message.findOrCreate({
    where: { streamId },
    defaults: { roomId, userId, content, sentAt, replyToId },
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
    include: [author(), replyTo()],
    order: [['id', 'DESC']],
    limit,
  });
  return rows.map((m) => m.toJSON()).reverse();
}

async function findMessageByStreamId(streamId) {
  const message = await Message.findOne({
    where: { streamId },
    include: [author(), replyTo()],
  });
  return message ? message.toJSON() : null;
}

// A message of the given room, used to check the target of a reply.
async function findMessageInRoom(id, roomId) {
  const message = await Message.findOne({ where: { id, roomId }, attributes: ['id'] });
  return message ? message.toJSON() : null;
}

async function countMessages(roomId) {
  return Message.count({ where: roomId ? { roomId } : {} });
}

module.exports = { saveMessageFromStream, listMessages, findMessageByStreamId, findMessageInRoom, countMessages };
