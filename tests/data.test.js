'use strict';

// Data layer tests: Sequelize models, relationships, constraints and persistence.
const { sequelize, userRepository, roomRepository, messageRepository } = require('../src/data');
const { User, ChatRoom, RoomMember, Message } = require('../src/data/models');
const { resetDatabase } = require('./helpers');

let alice;
let bob;

beforeAll(async () => {
  await resetDatabase();
  alice = await userRepository.createUser({ username: 'alice', displayName: 'Alice' });
  bob = await userRepository.createUser({ username: 'bob', displayName: 'Bob' });
});

afterAll(async () => {
  await sequelize.close();
});

describe('Data layer', () => {
  test('D1 migrations create all four tables', async () => {
    const tables = (await sequelize.getQueryInterface().showAllTables()).sort();
    expect(tables).toEqual(expect.arrayContaining(['chat_rooms', 'messages', 'room_members', 'users']));
  });

  test('D2 username must be unique (database constraint)', async () => {
    await expect(User.create({ username: 'alice', displayName: 'Other' })).rejects.toHaveProperty(
      'name',
      'SequelizeUniqueConstraintError'
    );
  });

  test('D3 model validation rejects an invalid username', async () => {
    await expect(User.create({ username: 'a b', displayName: 'X' })).rejects.toHaveProperty(
      'name',
      'SequelizeValidationError'
    );
  });

  test('D4 creating a room adds the creator as first member (transaction)', async () => {
    const room = await roomRepository.createRoom({ name: 'data-room', description: 'test', createdBy: alice.id });
    expect(await roomRepository.isMember(room.id, alice.id)).toBe(true);
    expect(await RoomMember.count({ where: { roomId: room.id } })).toBe(1);
  });

  test('D5 users and rooms have a many-to-many relationship', async () => {
    const room = await ChatRoom.findOne({ where: { name: 'data-room' } });
    await roomRepository.addMember(room.id, bob.id);
    const loaded = await roomRepository.findRoomById(room.id);
    expect(loaded.members.map((m) => m.username).sort()).toEqual(['alice', 'bob']);
    const bobRooms = await User.findByPk(bob.id, { include: ['rooms'] });
    expect(bobRooms.rooms.map((r) => r.name)).toContain('data-room');
  });

  test('D6 saving the same stream entry twice creates only one row (idempotent)', async () => {
    const room = await ChatRoom.findOne({ where: { name: 'data-room' } });
    const msg = { streamId: '100-0', roomId: room.id, userId: alice.id, content: 'hello', sentAt: new Date() };
    const first = await messageRepository.saveMessageFromStream(msg);
    const second = await messageRepository.saveMessageFromStream(msg);
    expect(first.created).toBe(true);
    expect(second.created).toBe(false);
    expect(await Message.count({ where: { streamId: '100-0' } })).toBe(1);
  });

  test('D7 a message for an unknown room violates the foreign key', async () => {
    await expect(
      messageRepository.saveMessageFromStream({
        streamId: '101-0', roomId: 99999, userId: alice.id, content: 'x', sentAt: new Date(),
      })
    ).rejects.toHaveProperty('name', 'SequelizeForeignKeyConstraintError');
  });

  test('D8 messages are returned oldest first and can be paged', async () => {
    const room = await ChatRoom.findOne({ where: { name: 'data-room' } });
    for (let i = 1; i <= 5; i += 1) {
      await messageRepository.saveMessageFromStream({
        streamId: `200-${i}`, roomId: room.id, userId: bob.id, content: `m${i}`, sentAt: new Date(),
      });
    }
    const latestThree = await messageRepository.listMessages(room.id, { limit: 3 });
    expect(latestThree.map((m) => m.content)).toEqual(['m3', 'm4', 'm5']);
    expect(latestThree[0].author.username).toBe('bob');
    const older = await messageRepository.listMessages(room.id, { limit: 3, before: latestThree[0].id });
    expect(older.map((m) => m.content)).toEqual(['hello', 'm1', 'm2']);
  });

  test('D9 deleting a room cascades to its members and messages', async () => {
    const room = await roomRepository.createRoom({ name: 'temp-room', createdBy: alice.id });
    await messageRepository.saveMessageFromStream({
      streamId: '300-0', roomId: room.id, userId: alice.id, content: 'bye', sentAt: new Date(),
    });
    await roomRepository.deleteRoom(room.id);
    expect(await Message.count({ where: { roomId: room.id } })).toBe(0);
    expect(await RoomMember.count({ where: { roomId: room.id } })).toBe(0);
  });

  test('D10 data is persistent: it survives a new database connection', async () => {
    const { Sequelize } = require('sequelize');
    const second = new Sequelize(process.env.DATABASE_URL, { logging: false });
    const [rows] = await second.query("SELECT content FROM messages WHERE stream_id = '100-0'");
    await second.close();
    expect(rows[0].content).toBe('hello');
  });

  test('D12 a reply stores the id of the answered message and lists it with a quote', async () => {
    const room = await ChatRoom.findOne({ where: { name: 'data-room' } });
    const { message: original } = await messageRepository.saveMessageFromStream({
      streamId: '400-0', roomId: room.id, userId: alice.id, content: 'question?', sentAt: new Date(),
    });
    await messageRepository.saveMessageFromStream({
      streamId: '400-1', roomId: room.id, userId: bob.id, content: 'answer', sentAt: new Date(), replyToId: original.id,
    });
    const reply = await messageRepository.findMessageByStreamId('400-1');
    expect(reply.replyToId).toBe(original.id);
    expect(reply.replyTo).toMatchObject({ id: original.id, content: 'question?' });
    expect(reply.replyTo.author.username).toBe('alice');
    expect(await messageRepository.findMessageInRoom(original.id, room.id)).toMatchObject({ id: original.id });
    expect(await messageRepository.findMessageInRoom(original.id, 99999)).toBeNull();
  });

  test('D11 room names are unique regardless of letter case (index on lower(name))', async () => {
    await ChatRoom.create({ name: 'case-room', createdBy: alice.id });
    await expect(ChatRoom.create({ name: 'CASE-Room', createdBy: alice.id })).rejects.toHaveProperty(
      'name',
      'SequelizeUniqueConstraintError'
    );
  });
});
