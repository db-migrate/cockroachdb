[![Build Status](https://travis-ci.org/db-migrate/cockroachdb.svg?branch=master)](https://travis-ci.org/db-migrate/cockroachdb)
[![Dependency Status](https://david-dm.org/db-migrate/cockroachdb.svg)](https://david-dm.org/db-migrate/cockroachdb)
[![devDependency Status](https://david-dm.org/db-migrate/cockroachdb/dev-status.svg)](https://david-dm.org/db-migrate/cockroachdb#info=devDependencies)


# cockroachdb
cockroachdb driver for db-migrate

## Installation

```
npm install db-migrate-cockroachdb
```

## Row TTL

A table gets a row TTL on creation:

```js
db.createTable('event', {
  columns: { id: { type: 'uuid', primaryKey: true }, expiresAt: 'timestamptz' },
  expire: 'expiresAt', // a column, or { raw: 'an SQL expression' }
  ttlJobCron: '@daily'
});
```

An existing table gets it, or loses it, with `setTableOptions`. `null` resets
an option; with neither `expire` nor `expireAfter` left, the TTL is turned off.
The previous options are learned, so reverting the migration restores them.

```js
db.setTableOptions('instruction', {
  expire: { raw: `CASE WHEN "state" = 'done' THEN "expiresAt" END` },
  ttlJobCron: '@daily'
});
```
