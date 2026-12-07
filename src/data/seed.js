'use strict';

// Data layer - demo data, inserted only when the database is empty.
const { sequelize, User } = require('./models');
const roomRepository = require('./repositories/roomRepository');

async function seedDemoData() {
  if ((await User.count()) > 0) return false;

  await sequelize.transaction(async (transaction) => {
    await User.bulkCreate(
      [
        { username: 'metin', displayName: 'Metin' },
        { username: 'mert', displayName: 'Mert Samet' },
        { username: 'kagan', displayName: 'Kağan' },
      ],
      { transaction }
    );
  });

  const metin = await User.findOne({ where: { username: 'metin' } });
  const room = await roomRepository.createRoom({
    name: 'general',
    description: 'Default room for everyone',
    createdBy: metin.id,
  });
  const others = await User.findAll({ where: { username: ['mert', 'kagan'] } });
  for (const user of others) await roomRepository.addMember(room.id, user.id);
  return true;
}

module.exports = { seedDemoData };
