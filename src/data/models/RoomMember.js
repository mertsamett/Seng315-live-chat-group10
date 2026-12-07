'use strict';

const { DataTypes } = require('sequelize');

// Join table for the many-to-many relation between users and chat rooms.
module.exports = (sequelize) =>
  sequelize.define(
    'RoomMember',
    {
      userId: { type: DataTypes.INTEGER, primaryKey: true },
      roomId: { type: DataTypes.INTEGER, primaryKey: true },
      joinedAt: {
        type: DataTypes.DATE,
        allowNull: false,
        defaultValue: DataTypes.NOW,
      },
    },
    { tableName: 'room_members', timestamps: false }
  );
