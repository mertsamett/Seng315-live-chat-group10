'use strict';

// API layer - central error handling.
// Every error ends here and is returned in one format:
//   { "error": { "code": "...", "message": "...", "details": [...] } }
const { AppError } = require('../errors');

function notFoundHandler(req, res) {
  res.status(404).json({ error: { code: 'NOT_FOUND', message: `Route ${req.method} ${req.originalUrl} not found` } });
}

// eslint-disable-next-line no-unused-vars
function errorHandler(err, req, res, next) {
  let status = 500;
  let body = { code: 'INTERNAL_ERROR', message: 'Something went wrong' };

  if (err instanceof AppError) {
    status = err.status;
    body = { code: err.code, message: err.message, ...(err.details ? { details: err.details } : {}) };
  } else if (err.type === 'entity.parse.failed') {
    status = 400;
    body = { code: 'INVALID_JSON', message: 'Request body is not valid JSON' };
  } else if (err.type === 'entity.too.large') {
    status = 413;
    body = { code: 'PAYLOAD_TOO_LARGE', message: 'Request body is too large' };
  } else if (err.name === 'SequelizeUniqueConstraintError') {
    status = 409;
    body = { code: 'CONFLICT', message: 'A record with the same unique value already exists' };
  } else if (err.name === 'SequelizeForeignKeyConstraintError') {
    status = 404;
    body = { code: 'NOT_FOUND', message: 'Referenced record does not exist' };
  } else if (err.name === 'SequelizeValidationError') {
    status = 400;
    body = { code: 'VALIDATION_ERROR', message: 'Invalid data', details: err.errors.map((e) => ({ field: e.path, message: e.message })) };
  } else if (err.name === 'MessagingUnavailableError') {
    status = 503;
    body = { code: 'SERVICE_UNAVAILABLE', message: err.message };
  } else if (err.name && err.name.startsWith('SequelizeConnection')) {
    status = 503;
    body = { code: 'SERVICE_UNAVAILABLE', message: 'Database is not available' };
  }

  if (status >= 500) console.error(`[api] ${req.method} ${req.originalUrl} -> ${status}: ${err.stack || err.message}`);
  res.status(status).json({ error: body });
}

module.exports = { errorHandler, notFoundHandler };
