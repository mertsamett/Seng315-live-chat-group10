'use strict';

// API layer - message status, health check and stream information
const express = require('express');
const { checkDatabase, messageRepository } = require('../../data');
const { checkRedis, getStreamInfo, getDeliveryState } = require('../../messaging');
const { validate } = require('../middleware/validate');
const schemas = require('../validation/schemas');
const asyncHandler = require('../asyncHandler');
const { unavailable, notFound } = require('../errors');

const router = express.Router();

// GET /api/messages/:streamId - what happened to a sent message?
//   200 { status: 'stored', message }      row exists in PostgreSQL
//   202 { status: 'queued' }               still in the Redis Stream, not processed yet
//   200 { status: 'failed', error }        moved to the dead-letter stream (final state)
//   404 NOT_FOUND                          no such message
router.get(
  '/messages/:streamId',
  validate(schemas.streamIdParam, 'params'),
  asyncHandler(async (req, res) => {
    const { streamId } = req.params;
    const message = await messageRepository.findMessageByStreamId(streamId);
    if (message) return res.json({ data: { status: 'stored', message } });

    if (!(await checkRedis())) throw unavailable('Messaging service (Redis) is not available');
    const delivery = await getDeliveryState(streamId);
    if (delivery.state === 'failed') {
      return res.json({ data: { status: 'failed', streamId, error: delivery.error, failedAt: delivery.failedAt } });
    }
    if (delivery.state === 'queued') return res.status(202).json({ data: { status: 'queued', streamId } });
    if (delivery.state === 'processed') {
      // The consumer may have stored it just after the first lookup.
      const stored = await messageRepository.findMessageByStreamId(streamId);
      if (stored) return res.json({ data: { status: 'stored', message: stored } });
    }
    throw notFound('Message');
  })
);

// GET /api/health - status of the API and of both backing services
router.get(
  '/health',
  asyncHandler(async (req, res) => {
    const [database, redis] = await Promise.all([checkDatabase(), checkRedis()]);
    const ok = database && redis;
    res.status(ok ? 200 : 503).json({
      status: ok ? 'ok' : 'degraded',
      services: { api: 'up', database: database ? 'up' : 'down', redis: redis ? 'up' : 'down' },
      uptimeSeconds: Math.round(process.uptime()),
      timestamp: new Date().toISOString(),
    });
  })
);

// GET /api/stream/info - length, consumer group and pending entries of the stream
router.get(
  '/stream/info',
  asyncHandler(async (req, res) => {
    if (!(await checkRedis())) throw unavailable('Messaging service (Redis) is not available');
    res.json({ data: await getStreamInfo() });
  })
);

module.exports = router;
