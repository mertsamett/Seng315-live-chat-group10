'use strict';

// Messaging layer tests: Redis Streams producer, consumer group, ACK, retry and dead-letter.
const config = require('../src/config/env');
const { sequelize, userRepository, roomRepository, messageRepository } = require('../src/data');
const {
  publishChatMessage,
  MessageConsumer,
  getStreamInfo,
  disconnectRedis,
  connectRedis,
  getDeliveryState,
} = require('../src/messaging');
const { parseEntry } = require('../src/messaging/consumer');
const { resetDatabase, resetRedis, waitFor, silentLog } = require('./helpers');

const { messages: STREAM, deadLetter: DEAD, group: GROUP } = config.streams;
let redis;
let user;
let room;
let deadStreamId; // set in M6, used in M9

const storeHandler = async (msg) => (await messageRepository.saveMessageFromStream(msg)).message;

async function pendingCount() {
  const groups = await redis.xInfoGroups(STREAM);
  return groups.find((g) => g.name === GROUP).pending;
}

beforeAll(async () => {
  await resetDatabase();
  redis = await resetRedis();
  user = await userRepository.createUser({ username: 'streamer', displayName: 'Streamer' });
  room = await roomRepository.createRoom({ name: 'stream-room', createdBy: user.id });
});

afterAll(async () => {
  await disconnectRedis();
  await sequelize.close();
});

describe('Messaging layer', () => {
  test('M1 producer appends an entry with XADD', async () => {
    const before = await redis.xLen(STREAM);
    const { streamId } = await publishChatMessage({ roomId: room.id, userId: user.id, content: 'produced' });
    expect(streamId).toMatch(/^\d+-\d+$/);
    expect(await redis.xLen(STREAM)).toBe(before + 1);
    const [entry] = await redis.xRange(STREAM, streamId, streamId);
    expect(entry.message).toMatchObject({ type: 'chat.message', content: 'produced', roomId: String(room.id) });
  });

  test('M2 stream entries are validated before processing', () => {
    expect(() => parseEntry('1-0', { type: 'chat.message', roomId: 'x', userId: '1', content: 'a', sentAt: new Date().toISOString() }))
      .toThrow('invalid roomId');
    expect(() => parseEntry('1-0', { type: 'chat.message', roomId: '1', userId: '1', content: '  ', sentAt: new Date().toISOString() }))
      .toThrow('invalid content');
    const sentAt = new Date().toISOString();
    expect(parseEntry('1-0', { type: 'chat.message', roomId: '1', userId: '1', content: 'a', sentAt }).replyToId).toBeNull();
    expect(parseEntry('1-0', { type: 'chat.message', roomId: '1', userId: '1', content: 'a', sentAt, replyToId: '7' }).replyToId).toBe(7);
    expect(() => parseEntry('1-0', { type: 'chat.message', roomId: '1', userId: '1', content: 'a', sentAt, replyToId: 'x' }))
      .toThrow('invalid replyToId');
  });

  test('M3 consumer group reads, stores and acknowledges (XREADGROUP + XACK)', async () => {
    const consumer = new MessageConsumer({ handler: storeHandler, log: silentLog });
    await consumer.start();
    const { streamId } = await publishChatMessage({ roomId: room.id, userId: user.id, content: 'consumed' });
    const stored = await waitFor(() => messageRepository.findMessageByStreamId(streamId));
    await consumer.stop();
    expect(stored.content).toBe('consumed');
    expect(await pendingCount()).toBe(0);
  });

  test('M4 an entry that can never be stored goes to the dead-letter stream', async () => {
    const consumer = new MessageConsumer({ handler: storeHandler, log: silentLog });
    await consumer.start();
    const { streamId } = await publishChatMessage({ roomId: 987654, userId: user.id, content: 'no such room' });
    const dead = await waitFor(async () => {
      const entries = await redis.xRange(DEAD, '-', '+');
      return entries.find((e) => e.message.originalId === streamId);
    });
    await consumer.stop();
    expect(dead.message.error).toMatch(/foreign key/);
    expect(await pendingCount()).toBe(0);
  });

  test('M5 a temporary failure is retried with XCLAIM and then succeeds', async () => {
    let failures = 0;
    const flakyHandler = async (msg) => {
      if (failures < 1) {
        failures += 1;
        throw new Error('database temporarily unavailable');
      }
      return storeHandler(msg);
    };
    const consumer = new MessageConsumer({ handler: flakyHandler, log: silentLog });
    await consumer.start();
    const { streamId } = await publishChatMessage({ roomId: room.id, userId: user.id, content: 'retry me' });
    const stored = await waitFor(() => messageRepository.findMessageByStreamId(streamId), { timeout: 8000 });
    await consumer.stop();
    expect(stored.content).toBe('retry me');
    expect(consumer.stats.retried).toBeGreaterThanOrEqual(1);
  });

  test('M6 after the maximum number of attempts the entry is dead-lettered', async () => {
    const alwaysFails = async () => {
      throw new Error('database down');
    };
    const consumer = new MessageConsumer({ handler: alwaysFails, log: silentLog });
    await consumer.start();
    const { streamId } = await publishChatMessage({ roomId: room.id, userId: user.id, content: 'never stored' });
    deadStreamId = streamId;
    const dead = await waitFor(async () => {
      const entries = await redis.xRange(DEAD, '-', '+');
      return entries.find((e) => e.message.originalId === streamId);
    }, { timeout: 10000 });
    await consumer.stop();
    expect(dead.message.error).toMatch(/failed after 3 attempts/);
  });

  test('M7 stream info reports length, consumer group and dead letters', async () => {
    const info = await getStreamInfo();
    expect(info.length).toBeGreaterThanOrEqual(4);
    expect(info.consumerGroup).toMatchObject({ name: GROUP, pending: 0 });
    expect(info.deadLetter.length).toBe(2);
  });

  test('M8 publishing while Redis is unavailable fails with a clear error', async () => {
    await disconnectRedis();
    await expect(publishChatMessage({ roomId: room.id, userId: user.id, content: 'x' })).rejects.toHaveProperty(
      'name',
      'MessagingUnavailableError'
    );
    ({ commandClient: redis } = await connectRedis());
  });

  test('M9 delivery state follows the entry: queued, processed, failed, unknown', async () => {
    const { streamId } = await publishChatMessage({ roomId: room.id, userId: user.id, content: 'tracked' });
    expect((await getDeliveryState(streamId)).state).toBe('queued'); // no consumer running yet
    const consumer = new MessageConsumer({ handler: storeHandler, log: silentLog });
    await consumer.start();
    await waitFor(() => messageRepository.findMessageByStreamId(streamId));
    await waitFor(async () => (await getDeliveryState(streamId)).state === 'processed');
    await consumer.stop();
    const failed = await getDeliveryState(deadStreamId);
    expect(failed).toMatchObject({ state: 'failed' });
    expect(failed.error).toMatch(/failed after 3 attempts/);
    expect((await getDeliveryState('1-0')).state).toBe('unknown');
  });
});
