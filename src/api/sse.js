'use strict';

// API layer - Server-Sent Events.
// Keeps an HTTP connection open and pushes every message of the room that the
// Messaging layer reports as stored ("message.persisted").
const { eventBus, EVENTS } = require('../messaging');

function openRoomEventStream(req, res, roomId) {
  res.set({
    'Content-Type': 'text/event-stream',
    'Cache-Control': 'no-cache',
    Connection: 'keep-alive',
    'X-Accel-Buffering': 'no',
  });
  res.flushHeaders();
  res.write(`event: ready\ndata: ${JSON.stringify({ roomId })}\n\n`);

  const onPersisted = (message) => {
    if (Number(message.roomId) !== Number(roomId)) return;
    res.write(`event: message\nid: ${message.streamId}\ndata: ${JSON.stringify(message)}\n\n`);
  };
  eventBus.on(EVENTS.MESSAGE_PERSISTED, onPersisted);

  // A message of this room that could not be stored (dead-letter stream).
  const onFailed = (failure) => {
    if (Number(failure.roomId) !== Number(roomId)) return;
    res.write(`event: failed\ndata: ${JSON.stringify({ streamId: failure.streamId, error: failure.error })}\n\n`);
  };
  eventBus.on(EVENTS.MESSAGE_DEAD_LETTERED, onFailed);

  // Comment line every 25 s so proxies do not close an idle connection.
  const heartbeat = setInterval(() => res.write(': keep-alive\n\n'), 25000);

  req.on('close', () => {
    clearInterval(heartbeat);
    eventBus.off(EVENTS.MESSAGE_PERSISTED, onPersisted);
    eventBus.off(EVENTS.MESSAGE_DEAD_LETTERED, onFailed);
  });
}

module.exports = { openRoomEventStream };
