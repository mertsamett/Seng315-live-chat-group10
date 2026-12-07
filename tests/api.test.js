'use strict';

// API layer tests (Supertest): REST endpoints, validation, error handling and
// the end-to-end flow API -> Redis Stream -> consumer -> PostgreSQL -> API.
const request = require('supertest');
const { createApp } = require('../src/api/app');
const { sequelize, messageRepository } = require('../src/data');
const { MessageConsumer, disconnectRedis } = require('../src/messaging');
const { resetDatabase, resetRedis, waitFor, silentLog } = require('./helpers');

const app = createApp();
let consumer;
let creator;
let guest;
let room;

beforeAll(async () => {
  await resetDatabase();
  await resetRedis();
  consumer = new MessageConsumer({
    handler: async (msg) => (await messageRepository.saveMessageFromStream(msg)).message,
    log: silentLog,
  });
  await consumer.start();
});

afterAll(async () => {
  await consumer.stop();
  await disconnectRedis();
  await sequelize.close();
});

describe('API layer - users', () => {
  test('A1 POST /api/users creates a user (201)', async () => {
    const res = await request(app).post('/api/users').send({ username: 'creator', displayName: 'Creator' });
    expect(res.status).toBe(201);
    expect(res.headers.location).toBe(`/api/users/${res.body.data.id}`);
    creator = res.body.data;
    guest = (await request(app).post('/api/users').send({ username: 'guest', displayName: 'Guest' })).body.data;
  });

  test('A2 duplicate username is rejected (409)', async () => {
    const res = await request(app).post('/api/users').send({ username: 'creator', displayName: 'Again' });
    expect(res.status).toBe(409);
    expect(res.body.error.code).toBe('CONFLICT');
  });

  test('A3 invalid body is rejected with field details (400)', async () => {
    const res = await request(app).post('/api/users').send({ username: 'a!' });
    expect(res.status).toBe(400);
    expect([...new Set(res.body.error.details.map((d) => d.field))].sort()).toEqual(['displayName', 'username']);
  });

  test('A4 unknown user id returns 404, non-numeric id returns 400', async () => {
    expect((await request(app).get('/api/users/9999')).status).toBe(404);
    expect((await request(app).get('/api/users/abc')).status).toBe(400);
  });
});

describe('API layer - rooms and members', () => {
  test('A5 POST /api/rooms creates a room and makes the creator a member', async () => {
    const res = await request(app).post('/api/rooms').send({ name: 'Project', description: 'HW2', createdBy: creator.id });
    expect(res.status).toBe(201);
    room = res.body.data;
    const detail = await request(app).get(`/api/rooms/${room.id}`);
    expect(detail.body.data.members.map((m) => m.id)).toEqual([creator.id]);
  });

  test('A6 room names are unique, case-insensitive (409)', async () => {
    const res = await request(app).post('/api/rooms').send({ name: 'project', createdBy: creator.id });
    expect(res.status).toBe(409);
  });

  test('A7 creating a room for an unknown user returns 404', async () => {
    const res = await request(app).post('/api/rooms').send({ name: 'Ghost room', createdBy: 4242 });
    expect(res.status).toBe(404);
  });

  test('A8 a non-member cannot send messages (403)', async () => {
    const res = await request(app).post(`/api/rooms/${room.id}/messages`).send({ userId: guest.id, content: 'hi' });
    expect(res.status).toBe(403);
    expect(res.body.error.code).toBe('FORBIDDEN');
  });

  test('A9 joining a room returns 201, joining again returns 200', async () => {
    const first = await request(app).post(`/api/rooms/${room.id}/members`).send({ userId: guest.id });
    const second = await request(app).post(`/api/rooms/${room.id}/members`).send({ userId: guest.id });
    expect(first.status).toBe(201);
    expect(second.status).toBe(200);
  });
});

describe('API layer - messages (end-to-end through Redis Streams)', () => {
  test('A10 POST message answers 202 and the consumer stores it', async () => {
    const res = await request(app).post(`/api/rooms/${room.id}/messages`).send({ userId: guest.id, content: '  Hello team!  ' });
    expect(res.status).toBe(202);
    expect(res.body.data).toMatchObject({ status: 'queued', content: 'Hello team!' });

    const { streamId } = res.body.data;
    const status = await waitFor(async () => {
      const r = await request(app).get(`/api/messages/${streamId}`);
      return r.status === 200 && r.body.data.status === 'stored' ? r.body.data : null;
    });
    expect(status.message.author.username).toBe('guest');

    const list = await request(app).get(`/api/rooms/${room.id}/messages`);
    expect(list.status).toBe(200);
    expect(list.body.data.map((m) => m.content)).toContain('Hello team!');
  });

  test('A11 empty and too long messages are rejected (400)', async () => {
    const empty = await request(app).post(`/api/rooms/${room.id}/messages`).send({ userId: guest.id, content: '   ' });
    const long = await request(app).post(`/api/rooms/${room.id}/messages`).send({ userId: guest.id, content: 'x'.repeat(1001) });
    expect(empty.status).toBe(400);
    expect(long.status).toBe(400);
  });

  test('A12 malformed JSON is rejected (400 INVALID_JSON)', async () => {
    const res = await request(app)
      .post(`/api/rooms/${room.id}/messages`)
      .set('Content-Type', 'application/json')
      .send('{"userId": 1, "content": ');
    expect(res.status).toBe(400);
    expect(res.body.error.code).toBe('INVALID_JSON');
  });

  test('A13 messages for an unknown room return 404', async () => {
    const res = await request(app).post('/api/rooms/9999/messages').send({ userId: guest.id, content: 'hi' });
    expect(res.status).toBe(404);
  });

  test('A22 a reply points to a stored message of the same room', async () => {
    const list = await request(app).get(`/api/rooms/${room.id}/messages`);
    const target = list.body.data[list.body.data.length - 1];
    const res = await request(app)
      .post(`/api/rooms/${room.id}/messages`)
      .send({ userId: guest.id, content: 'replying', replyToId: target.id });
    expect(res.status).toBe(202);
    expect(res.body.data.replyToId).toBe(target.id);

    const stored = await waitFor(async () => {
      const r = await request(app).get(`/api/messages/${res.body.data.streamId}`);
      return r.status === 200 && r.body.data.status === 'stored' ? r.body.data.message : null;
    });
    expect(stored.replyTo).toMatchObject({ id: target.id, content: target.content });

    const unknown = await request(app)
      .post(`/api/rooms/${room.id}/messages`)
      .send({ userId: guest.id, content: 'to nowhere', replyToId: 999999 });
    expect(unknown.status).toBe(400);
  });

  test('A14 limit query parameter is validated', async () => {
    expect((await request(app).get(`/api/rooms/${room.id}/messages?limit=500`)).status).toBe(400);
    expect((await request(app).get(`/api/rooms/${room.id}/messages?limit=1`)).body.data).toHaveLength(1);
  });
});

describe('API layer - deleting rooms, health and routing', () => {
  test('A15 only the creator can delete a room (403 then 204)', async () => {
    const forbidden = await request(app).delete(`/api/rooms/${room.id}?userId=${guest.id}`);
    expect(forbidden.status).toBe(403);
    const ok = await request(app).delete(`/api/rooms/${room.id}?userId=${creator.id}`);
    expect(ok.status).toBe(204);
    expect((await request(app).get(`/api/rooms/${room.id}`)).status).toBe(404);
  });

  test('A16 GET /api/health reports all services up', async () => {
    const res = await request(app).get('/api/health');
    expect(res.status).toBe(200);
    expect(res.body.services).toEqual({ api: 'up', database: 'up', redis: 'up' });
  });

  test('A17 GET /api/stream/info shows the consumer group', async () => {
    const res = await request(app).get('/api/stream/info');
    expect(res.status).toBe(200);
    expect(res.body.data.consumerGroup.pending).toBe(0);
  });

  test('A18 unknown API route returns 404 in the standard error format', async () => {
    const res = await request(app).get('/api/does-not-exist');
    expect(res.status).toBe(404);
    expect(res.body.error.code).toBe('NOT_FOUND');
  });
});

describe('API layer - message status and race conditions', () => {
  test('A19 status of an unknown stream id is 404', async () => {
    const res = await request(app).get('/api/messages/1-0');
    expect(res.status).toBe(404);
    expect(res.body.error.code).toBe('NOT_FOUND');
  });

  test('A20 a message that ends in the dead-letter stream reports status "failed"', async () => {
    const config = require('../src/config/env');
    const { getCommandClient } = require('../src/messaging/redisClient');
    // Entry for a room that does not exist -> permanent error -> dead-letter stream
    const streamId = await getCommandClient().xAdd(config.streams.messages, '*', {
      type: 'chat.message', roomId: '999999', userId: String(creator.id), content: 'lost room', sentAt: new Date().toISOString(),
    });
    const body = await waitFor(async () => {
      const r = await request(app).get(`/api/messages/${streamId}`);
      return r.status === 200 && r.body.data.status === 'failed' ? r.body.data : null;
    });
    expect(body.error).toMatch(/foreign key|violates/i);
  });

  test('A21 two requests for the same room name in different case: one 201, one 409', async () => {
    const results = await Promise.all([
      request(app).post('/api/rooms').send({ name: 'Race-Room', createdBy: creator.id }),
      request(app).post('/api/rooms').send({ name: 'race-room', createdBy: creator.id }),
    ]);
    expect(results.map((r) => r.status).sort()).toEqual([201, 409]);
    const rooms = (await request(app).get('/api/rooms')).body.data.filter((r) => r.name.toLowerCase() === 'race-room');
    expect(rooms).toHaveLength(1);
  });
});
