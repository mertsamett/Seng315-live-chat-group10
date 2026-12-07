'use strict';

// API layer - /api/rooms, room members and room messages
const express = require('express');
const { userRepository, roomRepository, messageRepository } = require('../../data');
const { publishChatMessage } = require('../../messaging');
const { validate } = require('../middleware/validate');
const schemas = require('../validation/schemas');
const asyncHandler = require('../asyncHandler');
const { notFound, conflict, forbidden, badRequest } = require('../errors');
const { openRoomEventStream } = require('../sse');

const router = express.Router();

async function requireRoom(id) {
  const room = await roomRepository.findRoomById(id);
  if (!room) throw notFound('Room');
  return room;
}

async function requireUser(id) {
  const user = await userRepository.findUserById(id);
  if (!user) throw notFound('User');
  return user;
}

// POST /api/rooms - create a room; the creator becomes its first member
router.post(
  '/',
  validate(schemas.createRoom),
  asyncHandler(async (req, res) => {
    await requireUser(req.body.createdBy);
    if (await roomRepository.findRoomByName(req.body.name)) {
      throw conflict(`Room "${req.body.name}" already exists`);
    }
    let room;
    try {
      room = await roomRepository.createRoom(req.body);
    } catch (err) {
      // Same name sent twice at the same moment: the unique index on lower(name) decides.
      if (err.name === 'SequelizeUniqueConstraintError') throw conflict(`Room "${req.body.name}" already exists`);
      throw err;
    }
    res.status(201).location(`/api/rooms/${room.id}`).json({ data: room });
  })
);

// GET /api/rooms - list rooms with member counts
router.get(
  '/',
  asyncHandler(async (req, res) => {
    res.json({ data: await roomRepository.listRooms() });
  })
);

// GET /api/rooms/:id - one room with its members
router.get(
  '/:id',
  validate(schemas.idParam, 'params'),
  asyncHandler(async (req, res) => {
    res.json({ data: await requireRoom(req.params.id) });
  })
);

// DELETE /api/rooms/:id?userId=1 - only the creator may delete a room
router.delete(
  '/:id',
  validate(schemas.idParam, 'params'),
  validate(schemas.deleteRoomQuery, 'query'),
  asyncHandler(async (req, res) => {
    const room = await requireRoom(req.params.id);
    if (room.createdBy !== req.validatedQuery.userId) throw forbidden('Only the creator of the room can delete it');
    await roomRepository.deleteRoom(room.id);
    res.status(204).end();
  })
);

// POST /api/rooms/:id/members - join a room
router.post(
  '/:id/members',
  validate(schemas.idParam, 'params'),
  validate(schemas.joinRoom),
  asyncHandler(async (req, res) => {
    await requireRoom(req.params.id);
    await requireUser(req.body.userId);
    const { member, created } = await roomRepository.addMember(req.params.id, req.body.userId);
    res.status(created ? 201 : 200).json({ data: member });
  })
);

// DELETE /api/rooms/:id/members/:userId - leave a room
router.delete(
  '/:id/members/:userId',
  validate(schemas.roomMemberParams, 'params'),
  asyncHandler(async (req, res) => {
    await requireRoom(req.params.id);
    const removed = await roomRepository.removeMember(req.params.id, req.params.userId);
    if (!removed) throw notFound('Membership');
    res.status(204).end();
  })
);

// POST /api/rooms/:id/messages - send a message (asynchronous)
// The message is written to the Redis Stream and the API answers 202 Accepted.
// The consumer stores it in PostgreSQL a moment later.
router.post(
  '/:id/messages',
  validate(schemas.idParam, 'params'),
  validate(schemas.sendMessage),
  asyncHandler(async (req, res) => {
    const roomId = req.params.id;
    const { userId, content } = req.body;
    const replyToId = req.body.replyToId || null;
    await requireRoom(roomId);
    await requireUser(userId);
    if (!(await roomRepository.isMember(roomId, userId))) {
      throw forbidden('User must join the room before sending messages');
    }
    if (replyToId && !(await messageRepository.findMessageInRoom(replyToId, roomId))) {
      throw badRequest('replyToId must be a stored message of this room');
    }

    const { streamId, sentAt } = await publishChatMessage({ roomId, userId, content, replyToId });
    res
      .status(202)
      .location(`/api/messages/${streamId}`)
      .json({ data: { streamId, status: 'queued', roomId, userId, content, replyToId, sentAt } });
  })
);

// GET /api/rooms/:id/messages?limit=50&before=120 - stored messages of a room
router.get(
  '/:id/messages',
  validate(schemas.idParam, 'params'),
  validate(schemas.listMessagesQuery, 'query'),
  asyncHandler(async (req, res) => {
    await requireRoom(req.params.id);
    res.json({ data: await messageRepository.listMessages(req.params.id, req.validatedQuery) });
  })
);

// GET /api/rooms/:id/events - Server-Sent Events: new stored messages of the room
router.get(
  '/:id/events',
  validate(schemas.idParam, 'params'),
  asyncHandler(async (req, res) => {
    await requireRoom(req.params.id);
    openRoomEventStream(req, res, req.params.id);
  })
);

module.exports = router;
