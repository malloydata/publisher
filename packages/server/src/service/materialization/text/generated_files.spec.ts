// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { FixedConnectionMap, MalloyConfig } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { pathToFileURL } from "url";
import { writeTempPackage } from "../../../test_helpers/temp_package";
import { packageFiles } from "./package_files";

/**
 * A generated file compiled over a runtime made for another model's file:
 * a cross-file parent's companion, compiled while the extension's model in
 * another folder loads. Its relative imports are written for its own
 * folder, so they resolve there, not beside the model the runtime was made
 * for.
 */
describe("GeneratedFiles.load", () => {
   let dir: string;
   let duckdb: DuckDBConnection;
   let config: MalloyConfig;

   beforeAll(() => {
      dir = writeTempPackage(
         {
            "latency/turns.malloy":
               'source: agent_turns is duckdb.sql("SELECT 1 AS turn_id")\n',
            "joined/turn_activity.malloy":
               "import { agent_turns } from '../latency/turns.malloy'\nsource: turn_activity is agent_turns\n",
         },
         { prefix: "publisher-genfiles-" },
      ).dir;
      duckdb = new DuckDBConnection("duckdb", ":memory:");
      config = new MalloyConfig({ connections: {} });
      config.wrapConnections(
         () => new FixedConnectionMap(new Map([["duckdb", duckdb]]), "duckdb"),
      );
   });

   afterAll(async () => {
      await duckdb.close();
      fs.rmSync(dir, { recursive: true, force: true });
   });

   it("resolves a generated file's imports from its own folder, not the runtime's model's", async () => {
      const companion = pathToFileURL(
         path.join(dir, "latency", "turns.malloy.materialize.malloy"),
      );
      const files = packageFiles(dir, "joined/turn_activity.malloy", config);
      const { model } = await files.compile(
         companion,
         new Map([
            [
               companion.href,
               "import { agent_turns__mat__base is agent_turns } from 'turns.malloy'\n",
            ],
         ]),
      );
      expect(model._modelDef.contents["agent_turns__mat__base"]).toBeDefined();
   });
});
