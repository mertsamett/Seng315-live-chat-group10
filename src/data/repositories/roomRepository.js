'use strict';

// Data layer - data access for chat rooms and memberships.
const { sequelize, ChatRoom, RoomMember, User } = require('../models');

// Creates the room and adds its creator as the first member in ONE transaction,
// so a room can never exist without its creator as a member.
async function createRoom({ name, description, createdBy }) {
  return sequelize.transaction(async (transaction) => {
    const room = await ChatRoom.create({ name, description, createdBy }, { transaction });
    await RoomMember.create({ userId: createdBy, roomId: room.id }, { transaction });
    return room.toJSON();
  });
}

async function listRooms() {
  const rooms = await ChatRoom.findAll({
    attributes: {
      include: [
        [
          sequelize.literal('(SELECT COUNT(*) FROM room_members rm WHERE rm.room_id = "ChatRoom"."id")'),
          'memberCount',
        ],
      ],
    },
    order: [['name', 'ASC']],
    raw: true,
  });
  return rooms.map((r) => ({ ...r, memberCount: Number(r.memberCount) }));
}

async function findRoomById(id) {
  const room = await ChatRoom.findByPk(id, {
    include: [
      {
        model: User,
        as: 'members',
        attributes: ['id', 'username', 'displayName'],
        through: { attributes: ['joinedAt'] },
      },
    ],
  });
  return room ? room.toJSON() : null;
}

// Case-insensitive lookup, so "General" and "general" count as the same room.
async function findRoomByName(name) {
  return ChatRoom.findOne({
    where: sequelize.where(sequelize.fn('lower', sequelize.col('name')), name.toLowerCase()),
    raw: true,
  });
}

async function deleteRoom(id) {
  // Members and messages are removed by ON DELETE CASCADE.
  return ChatRoom.destroy({ where: { id } });
}

async function addMember(roomId, userId) {
  const [member, created] = await RoomMember.findOrCreate({ where: { roomId, userId } });
  return { member: member.toJSON(), created };
}

async function removeMember(roomId, userId) {
  return RoomMember.destroy({ where: { roomId, userId } });
}

async function isMember(roomId, userId) {
  const count = await RoomMember.count({ where: { roomId, userId } });
  return count > 0;
}

module.exports = {
  createRoom,
  listRooms,
  findRoomById,
  findRoomByName,
  deleteRoom,
  addMember,
  removeMember,
  isMember,
};
