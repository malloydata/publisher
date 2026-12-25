// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The one store migration of 0.31.0. It only adds, so 0.30.x still opens the
// store, and an old row holds NULL in every added column. No column holds a
// secret, a hash of one, or a signed link.
//
// `version_bindings`: the stored tables a version is bound to. `content_hash`
// and `manifest_path` are those of the version's row in `versions` at the
// bind; a row counts only while both are equal. `manifest_path` has no query,
// and is NULL with `manifest_digest` for tables of the server's own runs.
// `binding` is JSON with a format number. What a stay on 0.30.x can have made
// stale is cleared at the next open (storage/store_mark.ts).
//
// `version_contracts`: `contract_file` is the exact text of the version's
// whole contract and `contract_hash` that text's hash; `contract_named` is
// true when the version's host named the file, false when it was captured;
// `inputs_hash` covers the schemas the version was compiled with;
// `capture_requests` is JSON, what a capture that ended without a contract
// asked for. `written_for` is contractRowGuard
// (service/address/contract_row_guard.ts) of the columns 0.30.x also writes;
// the added columns count only while it matches them.
//
// `input_observations`: the last reading of a table's schema, one row for a
// table and a connection. `input_key` is a digest, never a path or an SQL
// text. `connection_identity` is a digest of where the connection points and
// who logs in. `reader_version` is that of the code that read it.
// `last_attempt` is the start of the last check tried, `checked_at` that of the
// last one that finished, NULL while none has. `observed_schema` is what that
// one read, NULL when it found no table. `changed_at` is when a finished check
// last read something other than the one before it, NULL while none has.

import type { Migration } from "./migration";

export const bindingsContractsObservations: Migration = {
   id: 41,
   name: "bindings_contracts_observations",
   compatibleWithPrior: true,
   statements: [
      `
      CREATE TABLE IF NOT EXISTS version_bindings (
         environment_id VARCHAR NOT NULL,
         package_name VARCHAR NOT NULL,
         version_id VARCHAR NOT NULL,
         content_hash VARCHAR NOT NULL,
         manifest_path VARCHAR,
         manifest_digest VARCHAR,
         binding VARCHAR NOT NULL,
         PRIMARY KEY (environment_id, package_name, version_id)
      )
      `,
      "ALTER TABLE version_contracts ADD COLUMN IF NOT EXISTS contract_file VARCHAR",
      "ALTER TABLE version_contracts ADD COLUMN IF NOT EXISTS contract_hash VARCHAR",
      "ALTER TABLE version_contracts ADD COLUMN IF NOT EXISTS contract_named BOOLEAN",
      "ALTER TABLE version_contracts ADD COLUMN IF NOT EXISTS inputs_hash VARCHAR",
      "ALTER TABLE version_contracts ADD COLUMN IF NOT EXISTS capture_requests VARCHAR",
      "ALTER TABLE version_contracts ADD COLUMN IF NOT EXISTS written_for VARCHAR",
      `
      CREATE TABLE IF NOT EXISTS input_observations (
         environment_id VARCHAR NOT NULL,
         connection_name VARCHAR NOT NULL,
         input_key VARCHAR NOT NULL,
         connection_identity VARCHAR NOT NULL,
         reader_version INTEGER NOT NULL,
         last_attempt TIMESTAMP NOT NULL,
         checked_at TIMESTAMP,
         observed_schema VARCHAR,
         changed_at TIMESTAMP,
         PRIMARY KEY (environment_id, connection_name, input_key)
      )
      `,
   ],
};
