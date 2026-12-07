'use strict';

// Room names are unique regardless of letter case ("General" = "general").
// The API checks this before inserting; this unique index on lower(name) also
// protects the rule when two requests arrive at the same moment.
async function up({ context: queryInterface }) {
  const [duplicates] = await queryInterface.sequelize.query(
    'SELECT lower(name) AS name FROM chat_rooms GROUP BY lower(name) HAVING COUNT(*) > 1'
  );
  if (duplicates.length) {
    throw new Error(`Rename rooms with the same name before migrating: ${duplicates.map((d) => d.name).join(', ')}`);
  }
  await queryInterface.sequelize.query(
    'CREATE UNIQUE INDEX chat_rooms_name_lower_unique ON chat_rooms (lower(name))'
  );
}

async function down({ context: queryInterface }) {
  await queryInterface.sequelize.query('DROP INDEX IF EXISTS chat_rooms_name_lower_unique');
}

module.exports = { up, down };
