'use strict';

// Data layer - models and their relationships.
const { sequelize } = require('../sequelize');

const User = require('./User')(sequelize);
const ChatRoom = require('./ChatRoom')(sequelize);
const RoomMember = require('./RoomMember')(sequelize);
const Message = require('./Message')(sequelize);

// A user creates many rooms.
User.hasMany(ChatRoom, { foreignKey: 'createdBy', as: 'createdRooms' });
ChatRoom.belongsTo(User, { foreignKey: 'createdBy', as: 'creator' });

// Users and rooms: many-to-many through room_members.
User.belongsToMany(ChatRoom, { through: RoomMember, foreignKey: 'userId', otherKey: 'roomId', as: 'rooms' });
ChatRoom.belongsToMany(User, { through: RoomMember, foreignKey: 'roomId', otherKey: 'userId', as: 'members' });

// A room has many messages; a user writes many messages.
ChatRoom.hasMany(Message, { foreignKey: 'roomId', as: 'messages', onDelete: 'CASCADE' });
Message.belongsTo(ChatRoom, { foreignKey: 'roomId', as: 'room' });
User.hasMany(Message, { foreignKey: 'userId', as: 'messages', onDelete: 'CASCADE' });
Message.belongsTo(User, { foreignKey: 'userId', as: 'author' });

// A message may reply to an earlier message.
Message.belongsTo(Message, { foreignKey: 'replyToId', as: 'replyTo', onDelete: 'SET NULL' });

module.exports = { sequelize, User, ChatRoom, RoomMember, Message };
