// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// 0.18.1 (#1908): each read of an `#(index)` dimension, once per combination
// of the configured givens (`givens` is that combination as JSON, "" with
// none), so a later build reuses it while `read_key` matches and it is younger
// than the reuse limit (values_index.ts). `read_values` is a JSON list of
// [value, count] or [value, count, key].

import type { Migration } from "./migration";

export const dimensionValueReads: Migration = {
   id: 17,
   name: "dimension_value_reads",
   compatibleWithPrior: true,
   statements: [
      `
      CREATE TABLE IF NOT EXISTS dimension_value_reads (
         environment_name VARCHAR NOT NULL,
         package_name VARCHAR NOT NULL,
         dimension_key VARCHAR NOT NULL,
         givens VARCHAR NOT NULL,
         read_key VARCHAR NOT NULL,
         truncated BOOLEAN NOT NULL,
         read_values VARCHAR NOT NULL,
         read_at TIMESTAMP NOT NULL,
         PRIMARY KEY (environment_name, package_name, dimension_key, givens)
      )
      `,
   ],
};
