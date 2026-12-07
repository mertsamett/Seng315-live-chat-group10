'use strict';

// API layer - request validation rules (Joi).
const Joi = require('joi');
const config = require('../../config/env');

const id = Joi.number().integer().positive().required();

const schemas = {
  idParam: Joi.object({ id }),
  roomMemberParams: Joi.object({ id, userId: id }),
  streamIdParam: Joi.object({
    streamId: Joi.string().pattern(/^\d+-\d+$/).required().messages({
      'string.pattern.base': 'streamId must look like "1764763200000-0"',
    }),
  }),

  createUser: Joi.object({
    username: Joi.string().trim().min(3).max(30).pattern(/^[a-zA-Z0-9_]+$/).required().messages({
      'string.pattern.base': 'username may only contain letters, numbers and underscores',
    }),
    displayName: Joi.string().trim().min(1).max(50).required(),
  }),

  createRoom: Joi.object({
    name: Joi.string().trim().min(3).max(50).required(),
    description: Joi.string().trim().max(200).allow('').optional(),
    createdBy: id,
  }),

  deleteRoomQuery: Joi.object({ userId: id }),

  joinRoom: Joi.object({ userId: id }),

  sendMessage: Joi.object({
    userId: id,
    content: Joi.string().trim().min(1).max(config.message.maxLength).required().messages({
      'string.empty': 'content must not be empty',
      'string.max': `content must be at most ${config.message.maxLength} characters`,
    }),
    // Optional: id of a stored message of the same room that this message answers.
    replyToId: Joi.number().integer().positive().optional(),
  }),

  listMessagesQuery: Joi.object({
    limit: Joi.number().integer().min(1).max(100).default(50),
    before: Joi.number().integer().positive().optional(),
  }),
};

module.exports = schemas;
