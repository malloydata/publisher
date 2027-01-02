// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * When the warnings of a version's access rules are written to the log: once at its
 * publish, again when a bind changes them, and again when it is published after it,
 * or its package, was deleted. On DuckDB, through real builds.
 */

import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { linesMentioning } from "../../../test_helpers/log_lines";
import { serviceOverEnvironment } from "../../../test_helpers/materialization_service_harness";
import { installSettings } from "../../../test_helpers/settings_env";
import { writePackageFiles } from "../../../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../../test_helpers/temp_storage";
import { VersionRef } from "../../core/identity";
import { Environment } from "../../environment/environment";
import { __setPackageLoadPoolForTests } from "../../package/load/package_load_pool";
import { logger } from "../../../logger";
import type { MaterializationService } from "./materialization_service";
import { runStoreBindingResolverFor } from "./run_history";

const ENV_ID = "env-1";
const PKG = "rules-logged";
const VERSION = VersionRef.of("1.0.0");
const FILES = {
   "given.malloy":
      "##! experimental.givens\ngiven: ONE :: string\ngiven: MINE :: string\ngiven: ORG :: string",
   "gates.malloy": `##! experimental.givens
import "given.malloy"
source: other is warehouse.table('t')
#(access_filter) org = $ONE
source: ruled is other extend {}`,
   "model.malloy": `##! experimental.givens
import "given.malloy"
source: t is warehouse.table('t')
#(access_filter) org = $MINE
#(materialize)
source: gated is t -> { group_by: org; aggregate: m is n.sum() } extend { measure: total is m.sum() }
#(materialize)
source: away is t extend { dimension: o is concat(org, '') where: o = $ONE measure: total is n.sum() }
#(materialize)
source: as_text is t extend { where: org::string = $ORG measure: total is n.sum() }
#(materialize)
source: plain is t extend { where: org = $ORG measure: total is n.sum() }`,
};

describe("the log of the warnings of access rules", () => {
   let restore: () => void;
   let held: Awaited<ReturnType<typeof openTempStorage>>;
   let env: Environment;
   let service: MaterializationService;
   const sql = async (text: string) =>
      (await env.getMalloyConnection("warehouse")).runSQL(text);

   beforeAll(async () => {
      restore = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }).restore;
      await __setPackageLoadPoolForTests(null);
      held = await openTempStorage("access-logged-", { id: ENV_ID, name: "e" });
      env = await Environment.create("e", held.envPath, [
         {
            name: "warehouse",
            type: "duckdb",
            duckdbConnection: { setupSQL: "SELECT 1" },
         } as never,
      ]);
      env.bindVersions(held.repo, ENV_ID, {
         downloaderFor: (_name, location) => (staging) =>
            fs.promises.cp(location, staging, { recursive: true }),
      });
      env.setRunStoreBindingResolver(
         runStoreBindingResolverFor(held.repo, ENV_ID),
      );
      service = serviceOverEnvironment(
         () => held.repo,
         () => env,
      );
      await sql("CREATE TABLE base (org varchar, n int)");
      await sql("INSERT INTO base VALUES ('A', 1), ('B', 2)");
      await sql("CREATE TABLE t AS SELECT * FROM base");
      const location = path.join(held.root, "sources");
      writePackageFiles(location, FILES, {
         manifest: {
            name: PKG,
            version: "1.0.0",
            materialization: { scope: "package" },
         },
      });
      await env
         .getVersionService()!
         .publish(
            PKG,
            (staging) => fs.promises.cp(location, staging, { recursive: true }),
            { sourceLocation: location, promotion: "on-publish" },
         );
   }, 60_000);

   afterAll(async () => {
      logs.mockRestore();
      await env?.closeAllConnections().catch(() => undefined);
      await disposeTempStorage(held);
      restore();
      await __setPackageLoadPoolForTests(null);
   });

   /** A run that builds every table, or that keeps them and binds them again. */
   const run = async (forceRefresh: boolean) => {
      const { id } = await service.createMaterialization("e", PKG, {
         versionId: VERSION,
         forceRefresh,
      });
      for (const end = Date.now() + 60_000; Date.now() < end; ) {
         const now = await held.repo.getMaterializationById(id);
         if (now?.status === "FAILED") throw new Error(String(now.error));
         // A bind may still follow the record.
         if (now?.status === "MANIFEST_FILE_READY") return settle();
         await new Promise((resolve) => setTimeout(resolve, 20));
      }
      throw new Error("the run did not end");
   };
   const logs = spyOn(logger, "warn");
   /** What was logged since the last call: code and source. */
   const logged = () => {
      const lines = linesMentioning(logs, PKG)
         .filter(([m]) => m === "A warning of an access rule of a package")
         .map(([, fields]) => {
            const { code, subject } = fields as Record<string, string>;
            return `${code} ${subject}`;
         });
      logs.mockClear();
      return lines.sort();
   };
   const settle = () => new Promise((r) => setTimeout(r, 300));
   const viewNotTable = async () => {
      await sql("DROP TABLE t");
      await sql("CREATE VIEW t AS SELECT * FROM base");
   };
   const tableNotView = async () => {
      await sql("DROP VIEW t");
      await sql("CREATE TABLE t AS SELECT * FROM base");
   };

   const AT_LOAD = [
      "access-rule-answers-live away",
      "given-may-be-access-rule as_text",
   ];
   const publish = async () => {
      const location = path.join(held.root, "sources");
      await env
         .getVersionService()!
         .publish(
            PKG,
            (staging) => fs.promises.cp(location, staging, { recursive: true }),
            { sourceLocation: location, promotion: "on-publish" },
         );
      await settle();
   };

   it("is written once at the publish, and again only when a bind changes them", async () => {
      await settle();
      expect(logged()).toEqual(AT_LOAD);
      await run(true);
      await run(false);
      expect(logged()).toEqual([]);
      await viewNotTable();
      await run(false);
      expect(logged()).toEqual([
         "access-rule-answers-live away",
         "access-rule-answers-live gated",
         "given-may-be-access-rule as_text",
      ]);
      await run(false);
      expect(logged()).toEqual([]);
      await tableNotView();
      await run(true);
      expect(logged()).toEqual(AT_LOAD);
   }, 120_000);

   it("is written again where the package was deleted and published again", async () => {
      await env.deletePackage(PKG);
      logged();
      await publish();
      expect(logged()).toEqual(AT_LOAD);
   }, 60_000);

   it("is written again where the version was deleted and published again", async () => {
      await env.getVersionService()!.deleteVersion(PKG, "1.0.0");
      logged();
      await publish();
      expect(logged()).toEqual(AT_LOAD);
   }, 60_000);
});
