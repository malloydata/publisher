// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `connectionDefaults/1`: the frozen defaults of the connection fields a
 * stored identity hashes (docs/addressing-design.md §1.3). A field equal to
 * its default is dropped before hashing, so a connection that spells a
 * default out and one that leaves it unset have one identity.
 *
 * Frozen and versioned on its own: a release that adds an option with a
 * default moves nothing, because the option is dropped at its default. A
 * change to this table moves addresses, so it is a new version and an epoch
 * bump (§2), never an edit in place.
 *
 * Keyed by the field's path in the `Connection` schema, an array's elements
 * as `[]`.
 */

export const CONNECTION_DEFAULTS_VERSION = "connectionDefaults/1";

const POSTGRES_PORT = 5432;

export const CONNECTION_DEFAULTS: Readonly<Record<string, unknown>> =
   Object.freeze({
      "postgresConnection.port": POSTGRES_PORT,
      "mysqlConnection.port": 3306,
      "sqlserverConnection.port": 1433,
      "duckdbConnection.attachedDatabases[].postgresConnection.port":
         POSTGRES_PORT,
      "ducklakeConnection.catalog.postgresConnection.port": POSTGRES_PORT,
      managed: false,
   });
