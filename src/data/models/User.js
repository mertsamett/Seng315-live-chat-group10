'use strict';

const { DataTypes } = require('sequelize');

module.exports = (sequelize) =>
  sequelize.define(
    'User',
    {
      id: { type: DataTypes.INTEGER, primaryKey: true, autoIncrement: true },
      username: {
        type: DataTypes.STRING(30),
        allowNull: false,
        unique: true,
        validate: {
          len: [3, 30],
          is: /^[a-zA-Z0-9_]+$/,
        },
      },
      displayName: {
        type: DataTypes.STRING(50),
        allowNull: false,
        validate: { len: [1, 50] },
      },
    },
    { tableName: 'users' }
  );
