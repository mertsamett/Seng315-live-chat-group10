'use strict';

// Initial schema: users, chat_rooms, room_members, messages.
const { DataTypes } = require('sequelize');

async function up({ context: queryInterface }) {
  await queryInterface.createTable('users', {
    id: { type: DataTypes.INTEGER, primaryKey: true, autoIncrement: true },
    username: { type: DataTypes.STRING(30), allowNull: false, unique: true },
    display_name: { type: DataTypes.STRING(50), allowNull: false },
    created_at: { type: DataTypes.DATE, allowNull: false },
    updated_at: { type: DataTypes.DATE, allowNull: false },
  });

  await queryInterface.createTable('chat_rooms', {
    id: { type: DataTypes.INTEGER, primaryKey: true, autoIncrement: true },
    name: { type: DataTypes.STRING(50), allowNull: false, unique: true },
    description: { type: DataTypes.STRING(200), allowNull: true },
    created_by: {
      type: DataTypes.INTEGER,
      allowNull: false,
      references: { model: 'users', key: 'id' },
      onDelete: 'CASCADE',
    },
    created_at: { type: DataTypes.DATE, allowNull: false },
    updated_at: { type: DataTypes.DATE, allowNull: false },
  });

  await queryInterface.createTable('room_members', {
    user_id: {
      type: DataTypes.INTEGER,
      primaryKey: true,
      references: { model: 'users', key: 'id' },
      onDelete: 'CASCADE',
    },
    room_id: {
      type: DataTypes.INTEGER,
      primaryKey: true,
      references: { model: 'chat_rooms', key: 'id' },
      onDelete: 'CASCADE',
    },
    joined_at: { type: DataTypes.DATE, allowNull: false, defaultValue: DataTypes.NOW },
  });

  await queryInterface.createTable('messages', {
    id: { type: DataTypes.INTEGER, primaryKey: true, autoIncrement: true },
    room_id: {
      type: DataTypes.INTEGER,
      allowNull: false,
      references: { model: 'chat_rooms', key: 'id' },
      onDelete: 'CASCADE',
    },
    user_id: {
      type: DataTypes.INTEGER,
      allowNull: false,
      references: { model: 'users', key: 'id' },
      onDelete: 'CASCADE',
    },
    content: { type: DataTypes.STRING(1000), allowNull: false },
    stream_id: { type: DataTypes.STRING(40), allowNull: false, unique: true },
    sent_at: { type: DataTypes.DATE, allowNull: false },
    created_at: { type: DataTypes.DATE, allowNull: false },
    updated_at: { type: DataTypes.DATE, allowNull: false },
  });

  await queryInterface.addIndex('messages', ['room_id', 'created_at']);
}

async function down({ context: queryInterface }) {
  await queryInterface.dropTable('messages');
  await queryInterface.dropTable('room_members');
  await queryInterface.dropTable('chat_rooms');
  await queryInterface.dropTable('users');
}

module.exports = { up, down };
