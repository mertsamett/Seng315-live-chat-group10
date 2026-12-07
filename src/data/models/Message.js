'use strict';

const { DataTypes } = require('sequelize');

module.exports = (sequelize) =>
  sequelize.define(
    'Message',
    {
      id: { type: DataTypes.INTEGER, primaryKey: true, autoIncrement: true },
      roomId: { type: DataTypes.INTEGER, allowNull: false },
      userId: { type: DataTypes.INTEGER, allowNull: false },
      content: {
        type: DataTypes.STRING(1000),
        allowNull: false,
        validate: { len: [1, 1000] },
      },
      // Id of the Redis Stream entry that carried this message.
      // UNIQUE makes the consumer idempotent: the same entry can never be stored twice.
      streamId: {
        type: DataTypes.STRING(40),
        allowNull: false,
        unique: true,
      },
      sentAt: { type: DataTypes.DATE, allowNull: false },
      // Optional: the earlier message this one answers (null for a normal message).
      replyToId: { type: DataTypes.INTEGER, allowNull: true },
    },
    {
      tableName: 'messages',
      indexes: [{ fields: ['room_id', 'created_at'] }],
    }
  );
