'use strict';

// API layer - Express application.
const path = require('path');
const express = require('express');
const cors = require('cors');
const helmet = require('helmet');
const morgan = require('morgan');
const config = require('../config/env');
const usersRouter = require('./routes/users');
const roomsRouter = require('./routes/rooms');
const systemRouter = require('./routes/system');
const { errorHandler, notFoundHandler } = require('./middleware/errorHandler');

function createApp() {
  const app = express();

  app.disable('x-powered-by');
  app.use(helmet());
  app.use(cors());
  app.use(express.json({ limit: '10kb' }));
  if (config.env !== 'test') app.use(morgan(':method :url :status :response-time ms'));

  // REST API
  app.use('/api/users', usersRouter);
  app.use('/api/rooms', roomsRouter);
  app.use('/api', systemRouter);
  app.use('/api', notFoundHandler);

  // User interface (static files)
  app.use(express.static(path.join(__dirname, '..', '..', 'public')));

  app.use(errorHandler);
  return app;
}

module.exports = { createApp };
