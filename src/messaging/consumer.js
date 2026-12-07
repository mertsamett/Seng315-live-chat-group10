'use strict';

// Messaging layer - consumer group worker.
//
// Flow for every stream entry:
//   XREADGROUP  -> read new entries for this consumer group
//   handler()   -> store the message (Data layer, injected from outside)
//   XACK        -> confirm the entry, it leaves the pending list
//
// Failure handling:
//   * Permanent errors (invalid entry, unknown room/user) -> entry is copied to the
//     dead-letter stream and acknowledged, so it is not retried forever.
//   * Temporary errors (e.g. database down) -> entry is NOT acknowledged and stays
//     pending. The reclaim loop picks it up again with XCLAIM. After
//     maxDeliveries attempts it is moved to the dead-letter stream.
const config = require('../config/env');
const { getCommandClient, getConsumerClient } = require('./redisClient');
const { eventBus, EVENTS } = require('./eventBus');

class InvalidStreamEntryError extends Error {
  constructor(message) {
    super(message);
    this.name = 'InvalidStreamEntryError';
  }
}

const PERMANENT_ERRORS = new Set([
  'InvalidStreamEntryError',
  'SequelizeForeignKeyConstraintError',
  'SequelizeValidationError',
]);

function isPermanentError(err) {
  return PERMANENT_ERRORS.has(err && err.name);
}

// Turns the raw stream fields (all strings) into a typed, validated object.
function parseEntry(id, fields) {
  const roomId = Number(fields.roomId);
  const userId = Number(fields.userId);
  const content = typeof fields.content === 'string' ? fields.content.trim() : '';
  const sentAt = new Date(fields.sentAt);

  if (fields.type !== 'chat.message') throw new InvalidStreamEntryError(`unknown type "${fields.type}"`);
  if (!Number.isInteger(roomId) || roomId <= 0) throw new InvalidStreamEntryError('invalid roomId');
  if (!Number.isInteger(userId) || userId <= 0) throw new InvalidStreamEntryError('invalid userId');
  if (!content || content.length > config.message.maxLength) throw new InvalidStreamEntryError('invalid content');
  if (Number.isNaN(sentAt.getTime())) throw new InvalidStreamEntryError('invalid sentAt');

  let replyToId = null;
  if (fields.replyToId !== undefined && fields.replyToId !== '') {
    replyToId = Number(fields.replyToId);
    if (!Number.isInteger(replyToId) || replyToId <= 0) throw new InvalidStreamEntryError('invalid replyToId');
  }

  return { streamId: id, roomId, userId, content, sentAt, replyToId };
}

class MessageConsumer {
  /**
   * @param {object} options
   * @param {(msg: object) => Promise<object>} options.handler stores the message, returns the saved row
   */
  constructor({ handler, streamConfig = config.streams, log = console } = {}) {
    if (typeof handler !== 'function') throw new Error('MessageConsumer needs a handler function');
    this.handler = handler;
    this.cfg = streamConfig;
    this.log = log;
    this.running = false;
    this.readLoop = null;
    this.reclaimTimer = null;
    this.stats = { processed: 0, deadLettered: 0, retried: 0, lastError: null };
  }

  // Creates the consumer group (and the stream, with MKSTREAM) if they do not exist yet.
  async ensureGroup() {
    try {
      await getCommandClient().xGroupCreate(this.cfg.messages, this.cfg.group, '0', { MKSTREAM: true });
      this.log.log(`[messaging] consumer group "${this.cfg.group}" created on "${this.cfg.messages}"`);
    } catch (err) {
      if (!String(err.message).includes('BUSYGROUP')) throw err; // group already exists -> fine
    }
  }

  async start() {
    if (this.running) return;
    await this.ensureGroup();
    this.running = true;
    this.readLoop = this.loop();
    this.reclaimTimer = setInterval(() => {
      this.reclaimPending().catch(async (err) => {
        if (String(err.message).includes('NOGROUP')) return; // the read loop recreates the group
        this.log.error(`[messaging] reclaim failed: ${err.message}`);
      });
    }, Math.max(1000, Math.floor(this.cfg.reclaimIdleMs / 2)));
    this.log.log(`[messaging] consumer "${this.cfg.consumer}" listening on "${this.cfg.messages}"`);
  }

  async stop() {
    this.running = false;
    if (this.reclaimTimer) clearInterval(this.reclaimTimer);
    this.reclaimTimer = null;
    if (this.readLoop) await this.readLoop;
    this.readLoop = null;
  }

  async loop() {
    while (this.running) {
      try {
        const response = await getConsumerClient().xReadGroup(
          this.cfg.group,
          this.cfg.consumer,
          { key: this.cfg.messages, id: '>' }, // '>' = entries never delivered to this group
          { COUNT: this.cfg.batchSize, BLOCK: this.cfg.blockMs }
        );
        if (!response) continue; // BLOCK timed out, nothing new

        for (const stream of response) {
          for (const entry of stream.messages) {
            await this.processEntry(entry.id, entry.message);
          }
        }
      } catch (err) {
        if (!this.running) break;
        this.stats.lastError = err.message;
        this.log.error(`[messaging] read failed: ${err.message}`);
        await this.recoverGroupIfMissing(err);
        await new Promise((resolve) => setTimeout(resolve, 1000));
      }
    }
  }

  // If Redis restarted without its data (e.g. an in-memory instance), the stream and the
  // group are gone and XREADGROUP answers NOGROUP. Recreate the group from id 0 so the
  // entries written after the restart are still processed.
  async recoverGroupIfMissing(err) {
    if (!String(err && err.message).includes('NOGROUP')) return;
    try {
      await this.ensureGroup();
    } catch (e) {
      this.log.error(`[messaging] could not recreate consumer group: ${e.message}`);
    }
  }

  async processEntry(id, fields) {
    const redis = getCommandClient();
    try {
      const parsed = parseEntry(id, fields);
      const saved = await this.handler(parsed);
      await redis.xAck(this.cfg.messages, this.cfg.group, id);
      this.stats.processed += 1;
      this.log.log(`[messaging] ${id} stored as message #${saved.id} and acknowledged (XACK)`);
      eventBus.emit(EVENTS.MESSAGE_PERSISTED, saved);
      return 'acked';
    } catch (err) {
      this.stats.lastError = err.message;
      if (isPermanentError(err)) {
        await this.moveToDeadLetter(id, fields, err.message);
        return 'dead-lettered';
      }
      this.log.warn(`[messaging] ${id} failed (${err.message}); left pending for retry`);
      return 'pending';
    }
  }

  // Copies the entry to the dead-letter stream and acknowledges the original.
  // The failure is also recorded in a hash (original id -> reason) before the XACK,
  // so GET /api/messages/:streamId can report "failed" instead of "queued".
  async moveToDeadLetter(id, fields, reason) {
    const redis = getCommandClient();
    const error = String(reason).slice(0, 300);
    const failedAt = new Date().toISOString();
    if (this.cfg.failedIndex) await redis.hSet(this.cfg.failedIndex, id, JSON.stringify({ error, failedAt }));
    await redis.xAdd(this.cfg.deadLetter, '*', { ...(fields || {}), originalId: id, error, failedAt });
    await redis.xAck(this.cfg.messages, this.cfg.group, id);
    this.stats.deadLettered += 1;
    this.log.warn(`[messaging] ${id} moved to dead-letter stream (${reason})`);
    const roomId = Number(fields && fields.roomId);
    eventBus.emit(EVENTS.MESSAGE_DEAD_LETTERED, { streamId: id, roomId: Number.isInteger(roomId) ? roomId : null, error });
  }

  // Retries entries that were delivered but never acknowledged
  // (for example because the database was down or a previous process crashed).
  async reclaimPending() {
    const redis = getCommandClient();
    const pending = await redis.xPendingRange(this.cfg.messages, this.cfg.group, '-', '+', 50);

    for (const item of pending) {
      if (item.millisecondsSinceLastDelivery < this.cfg.reclaimIdleMs) continue;

      if (item.deliveriesCounter >= this.cfg.maxDeliveries) {
        const [entry] = await redis.xRange(this.cfg.messages, item.id, item.id);
        await this.moveToDeadLetter(item.id, entry ? entry.message : {}, `failed after ${item.deliveriesCounter} attempts`);
        continue;
      }

      // XCLAIM moves ownership to this consumer and increases the delivery counter.
      const claimed = await redis.xClaim(
        this.cfg.messages, this.cfg.group, this.cfg.consumer, this.cfg.reclaimIdleMs, item.id
      );
      for (const entry of claimed) {
        if (!entry) continue;
        this.stats.retried += 1;
        this.log.log(`[messaging] retrying ${entry.id} (attempt ${item.deliveriesCounter + 1})`);
        await this.processEntry(entry.id, entry.message);
      }
    }
  }
}

module.exports = { MessageConsumer, parseEntry, isPermanentError, InvalidStreamEntryError };
