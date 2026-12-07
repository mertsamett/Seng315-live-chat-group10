'use strict';

// API layer - /api/users
const express = require('express');
const { userRepository } = require('../../data');
const { validate } = require('../middleware/validate');
const schemas = require('../validation/schemas');
const asyncHandler = require('../asyncHandler');
const { notFound, conflict } = require('../errors');

const router = express.Router();

// POST /api/users - register a user
router.post(
  '/',
  validate(schemas.createUser),
  asyncHandler(async (req, res) => {
    const existing = await userRepository.findUserByUsername(req.body.username);
    if (existing) throw conflict(`Username "${req.body.username}" is already taken`);
    const user = await userRepository.createUser(req.body);
    res.status(201).location(`/api/users/${user.id}`).json({ data: user });
  })
);

// GET /api/users - list users
router.get(
  '/',
  asyncHandler(async (req, res) => {
    res.json({ data: await userRepository.listUsers() });
  })
);

// GET /api/users/:id - one user
router.get(
  '/:id',
  validate(schemas.idParam, 'params'),
  asyncHandler(async (req, res) => {
    const user = await userRepository.findUserById(req.params.id);
    if (!user) throw notFound('User');
    res.json({ data: user });
  })
);

module.exports = router;
