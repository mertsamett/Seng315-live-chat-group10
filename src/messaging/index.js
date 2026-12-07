'use strict';

// Public interface of the Messaging layer.
const { connectRedis, disconnectRedis, isRedisReady, getCommandClient } = require('./redisClient');
const { publishChatMessage, MessagingUnavailableError } = require('./producer');
const { MessageConsumer } = require('./consumer');
const { getStreamInfo } = require('./streamInfo');
const { getDeliveryState } = require('./messageStatus');
const { eventBus, EVENTS } = require('./eventBus');

async function checkRedis() {
  try {
    return isRedisReady() && (await getCommandClient().ping()) === 'PONG';
  } catch {
    return false;
  }
}

module.exports = {
  connectRedis,
  disconnectRedis,
  checkRedis,
  publishChatMessage,
  MessagingUnavailableError,
  MessageConsumer,
  getStreamInfo,
  getDeliveryState,
  eventBus,
  EVENTS,
};
