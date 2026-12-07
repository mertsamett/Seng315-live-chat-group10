'use strict';

// API layer - application error with an HTTP status and a machine-readable code.
class AppError extends Error {
  constructor(status, code, message, details) {
    super(message);
    this.name = 'AppError';
    this.status = status;
    this.code = code;
    this.details = details;
  }
}

const errors = {
  badRequest: (message, details) => new AppError(400, 'VALIDATION_ERROR', message, details),
  forbidden: (message) => new AppError(403, 'FORBIDDEN', message),
  notFound: (what) => new AppError(404, 'NOT_FOUND', `${what} not found`),
  conflict: (message) => new AppError(409, 'CONFLICT', message),
  unavailable: (message) => new AppError(503, 'SERVICE_UNAVAILABLE', message),
};

module.exports = { AppError, ...errors };
