// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Test-only preload, opt-in: run the specs against a locally built
 * (unsigned) `bigquery` extension instead of the community release, to try an
 * extension fix before it ships.
 *
 *     PUBLISHER_TEST_BIGQUERY_EXTENSION=/path/to/bigquery.duckdb_extension \
 *       bun test --preload ./src/test_helpers/local_bigquery_extension.ts <specs>
 *
 * Unset, it changes nothing. Set, it installs that file into a private
 * extension directory (`INSTALL '<path>'`, so DuckDB writes the install
 * record that matches it), and every instance a test opens without its own
 * `extension_directory` uses that directory, allows unsigned extensions, and
 * allows extension metadata that names a DuckDB commit rather than a release
 * tag (an extension's own CI checks DuckDB out without tags, so a build from
 * the v2.0.1 tag stamps the tag's commit). Publisher's own
 * `INSTALL bigquery FROM community` then keeps the installed copy and
 * `LOAD bigquery` loads it; other extensions install into the private
 * directory as they would anywhere. The user's extension directory is never
 * written. Pointing it at the released binary gives a like-for-like control.
 *
 * Only instance options change: no connection method is wrapped, so the
 * hard-close audit of db-duckdb's connection classes still holds.
 *
 * Production never loads this.
 */

import { DuckDBInstance } from "@duckdb/node-api";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";

const extensionPath = process.env.PUBLISHER_TEST_BIGQUERY_EXTENSION;

if (extensionPath) {
   if (!fs.existsSync(extensionPath)) {
      throw new Error(
         `PUBLISHER_TEST_BIGQUERY_EXTENSION names no file: ${extensionPath}`,
      );
   }
   const extensionDirectory = fs.mkdtempSync(
      path.join(os.tmpdir(), "publisher-test-extensions-"),
   );
   const instanceOptions = {
      extension_directory: extensionDirectory,
      allow_unsigned_extensions: "true",
      allow_extensions_metadata_mismatch: "true",
   };

   const installer = await DuckDBInstance.create(":memory:", instanceOptions);
   try {
      const connection = await installer.connect();
      await connection.run(`INSTALL '${extensionPath.replaceAll("'", "''")}'`);
      connection.closeSync();
   } finally {
      installer.closeSync();
   }

   type Internals = {
      buildInstanceOptions(opts?: unknown): Record<string, string>;
   };
   const proto = DuckDBConnection.prototype as unknown as Internals;
   const buildInstanceOptions = proto.buildInstanceOptions;
   proto.buildInstanceOptions = function (this: Internals, opts?: unknown) {
      const options = buildInstanceOptions.call(this, opts);
      options["extension_directory"] ??= extensionDirectory;
      options["allow_unsigned_extensions"] = "true";
      options["allow_extensions_metadata_mismatch"] = "true";
      return options;
   };
}
