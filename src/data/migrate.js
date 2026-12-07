'use strict';

// Data layer - schema migrations with Umzug (the migration library used by Sequelize).
// Applied migrations are recorded in the "SequelizeMeta" table, so each one runs once.
const path = require('path');
const { Umzug, SequelizeStorage } = require('umzug');
const { sequelize } = require('./sequelize');

const umzug = new Umzug({
  migrations: {
    glob: ['migrations/*.js', { cwd: __dirname }],
    resolve: ({ name, path: filePath, context }) => {
      const migration = require(filePath);
      return {
        name: path.basename(name),
        up: async () => migration.up({ context }),
        down: async () => migration.down({ context }),
      };
    },
  },
  context: sequelize.getQueryInterface(),
  storage: new SequelizeStorage({ sequelize }),
  logger: undefined,
});

async function runMigrations() {
  return umzug.up();
}

async function revertAllMigrations() {
  return umzug.down({ to: 0 });
}

// Allows "node src/data/migrate.js" and "node src/data/migrate.js down".
if (require.main === module) {
  const action = process.argv[2] === 'down' ? revertAllMigrations : runMigrations;
  action()
    .then((done) => {
      console.log(`[data] migrations ${process.argv[2] === 'down' ? 'reverted' : 'applied'}:`,
        done.map((m) => m.name).join(', ') || 'none');
      return sequelize.close();
    })
    .catch((err) => {
      console.error('[data] migration failed:', err.message);
      process.exit(1);
    });
}

module.exports = { runMigrations, revertAllMigrations };
