'use strict';

// Replies: a message may point to an earlier message it answers.
// ON DELETE SET NULL keeps the reply when the original message is removed.
const { DataTypes } = require('sequelize');

async function up({ context: queryInterface }) {
  await queryInterface.addColumn('messages', 'reply_to_id', {
    type: DataTypes.INTEGER,
    allowNull: true,
    references: { model: 'messages', key: 'id' },
    onDelete: 'SET NULL',
  });
}

async function down({ context: queryInterface }) {
  await queryInterface.removeColumn('messages', 'reply_to_id');
}

module.exports = { up, down };
