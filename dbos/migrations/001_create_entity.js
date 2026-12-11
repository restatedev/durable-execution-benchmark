// A1: one row per entity with 10 counters (WORKLOAD.md §7). The preload of 1M rows is part of the harness.
exports.up = async function (knex) {
  await knex.raw('CREATE TABLE entity (id text PRIMARY KEY, vals bigint[] NOT NULL)');
};

exports.down = async function (knex) {
  await knex.schema.dropTable('entity');
};
