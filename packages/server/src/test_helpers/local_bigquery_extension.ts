// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Test-only preload, opt-in: run the BigQuery specs against a locally built
 * (unsigned) `bigquery` extension instead of the community release, to try an
 * extension fix before it ships.
 *
 *     PUBLISHER_TEST_BIGQUERY_EXTENSION=/path/to/bigquery.duckdb_extension \
 *       bun test --preload ./src/test_helpers/local_bigquery_extension.ts <spec>
 *
 * Unset, it changes nothing. Set, every instance a test opens allows unsigned
 * extensions and extension metadata that names a DuckDB commit rather than a
 * release tag (an extension's own CI checks DuckDB out without tags, so a
 * build from the v2.0.1 tag stamps the tag's commit hash), and Publisher's
 * `INSTALL bigquery …` / `LOAD bigquery` load that file instead. No extension
 * directory is written, so the community copy other runs use is untouched.
 *
 * Production never loads this.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import * as fs from "fs";

const extensionPath = process.env.PUBLISHER_TEST_BIGQUERY_EXTENSION;

if (extensionPath) {
   if (!fs.existsSync(extensionPath)) {
      throw new Error(
         `PUBLISHER_TEST_BIGQUERY_EXTENSION names no file: ${extensionPath}`,
      );
   }
   type Internals = {
      buildInstanceOptions(opts?: unknown): Record<string, string>;
      runSQL(sql: string, ...rest: unknown[]): Promise<unknown>;
   };
   const proto = DuckDBConnection.prototype as unknown as Internals;

   const buildInstanceOptions = proto.buildInstanceOptions;
   proto.buildInstanceOptions = function (this: Internals, opts?: unknown) {
      const options = buildInstanceOptions.call(this, opts);
      options["allow_unsigned_extensions"] = "true";
      options["allow_extensions_metadata_mismatch"] = "true";
      return options;
   };

   const literal = `'${extensionPath.replaceAll("'", "''")}'`;
   const runSQL = proto.runSQL;
   proto.runSQL = function (this: Internals, sql: string, ...rest: unknown[]) {
      const trimmed = typeof sql === "string" ? sql.trim() : sql;
      if (typeof trimmed === "string") {
         if (/^INSTALL\s+bigquery\b[^;]*;?$/i.test(trimmed)) {
            return runSQL.call(this, "SELECT 1", ...rest);
         }
         if (/^LOAD\s+bigquery\s*;?$/i.test(trimmed)) {
            return runSQL.call(this, `LOAD ${literal};`, ...rest);
         }
      }
      return runSQL.call(this, sql, ...rest);
   };
}
