// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// docs/publisher-v1.md, step 3: connections' and destinations' storage-owned
// settings, and their secrets split out into `secrets`. The expand step of
// three: this release writes `settings` (no secret inside) and a `secrets` row
// beside the `config` the release before reads, and reads `config` still, so
// a rollback, which writes `config` alone, loses nothing. The release that
// reads `settings` rebuilds it from `config` first; a later one stops writing
// `config`. `ciphertext` holds the secrets as text, `key_id` NULL, until
// encryption (the plan's open question 5); VARCHAR rather than BLOB, which
// DuckDB and Postgres spell differently.

import type { Migration } from "./migration";

export const settingsAndSecrets: Migration = {
   id: 28,
   name: "settings_and_secrets",
   compatibleWithPrior: true,
   statements: [
      `CREATE TABLE IF NOT EXISTS secrets (
         ref VARCHAR PRIMARY KEY,
         ciphertext VARCHAR NOT NULL,
         key_id VARCHAR,
         created_at TIMESTAMP NOT NULL,
         updated_at TIMESTAMP NOT NULL
      )`,
      "ALTER TABLE connections ADD COLUMN IF NOT EXISTS settings JSON",
      "ALTER TABLE connections ADD COLUMN IF NOT EXISTS secret_ref VARCHAR",
      "ALTER TABLE storage_destinations ADD COLUMN IF NOT EXISTS settings JSON",
      "ALTER TABLE storage_destinations ADD COLUMN IF NOT EXISTS secret_ref VARCHAR",
   ],
};
