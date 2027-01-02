// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a database's relation is now, and what it was at a build, each decide whether a
 * stored table answers an access rule; and a given that a gate reads is protected in
 * every file of its package. On DuckDB, through real builds.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { serviceOverEnvironment } from "../../../test_helpers/materialization_service_harness";
import { installSettings } from "../../../test_helpers/settings_env";
import { heldModel } from "../../../test_helpers/spec_environment";
import { writePackageFiles } from "../../../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../../test_helpers/temp_storage";
import { parsePackageName, VersionRef } from "../../core/identity";
import { Environment } from "../../environment/environment";
import { unrecordedAudit } from "../../governance/access_record";
import { __setPackageLoadPoolForTests } from "../../package/load/package_load_pool";
import { QueryPrivileges } from "../../query/model_query_request";
import type { MaterializationService } from "./materialization_service";
import { runStoreBindingResolverFor } from "./run_history";

const ENV_ID = "env-1";
const PKG = "over";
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

describe("stored tables under an access rule, as their database changes", () => {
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
      held = await openTempStorage("access-time-", { id: ENV_ID, name: "e" });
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
         if (now?.status === "MANIFEST_FILE_READY") return;
         await new Promise((resolve) => setTimeout(resolve, 20));
      }
      throw new Error("the run did not end");
   };
   const answers = async (source: string) => {
      const pkg = await env.getPackage(parsePackageName(PKG), false, {
         versionId: VERSION,
      });
      const model = (await heldModel(pkg, "model.malloy"))!;
      const answer = await model.runQuery(
         unrecordedAudit(),
         {
            query: `run: ${source} -> { aggregate: total }`,
            givens: { MINE: "A", ONE: "A", ORG: "A" },
         } as never,
         QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
      );
      expect(answer.compactResult as unknown).toEqual([{ total: 1 }]);
      return answer.path?.servedBy.kind === "live" ? "live" : "stored";
   };
   const viewNotTable = async () => {
      await sql("DROP TABLE t");
      await sql("CREATE VIEW t AS SELECT * FROM base");
   };
   const tableNotView = async () => {
      await sql("DROP VIEW t");
      await sql("CREATE TABLE t AS SELECT * FROM base");
   };

   it("follows the relation, now and at the build", async () => {
      await run(true);
      expect(await answers("gated")).toBe("stored");
      await viewNotTable();
      await run(false);
      expect(await answers("gated")).toBe("live");
      await tableNotView();
      await run(false);
      expect(await answers("gated")).toBe("stored");
      await viewNotTable();
      await run(true);
      expect(await answers("gated")).toBe("live");
      // A table again, but what is stored was made from the view.
      await tableNotView();
      await run(false);
      expect(await answers("gated")).toBe("live");
      await run(true);
      expect(await answers("gated")).toBe("stored");
   }, 120_000);

   it("warns of a `where:` over a cast, with a given that nothing marks", async () => {
      await run(true);
      const pkg = await env.getPackage(parsePackageName(PKG), false, {
         versionId: VERSION,
      });
      const { warnings = [] } = pkg.getPackageMetadata({
         accessRuleWarnings: true,
      });
      const found = warnings.filter(
         ({ code }) => code === "given-may-be-access-rule",
      );
      expect(found).toEqual([
         {
            code: "given-may-be-access-rule",
            model: "model.malloy",
            subject: "as_text",
            severity: "warn",
            message:
               'A `where:` of source "as_text" compares $ORG with a value that is computed from `org`, not with a stored column. ' +
               "$ORG is not marked `#(secure)` and no gate reads it, so it is taken for a filter, and stored tables answer the source. " +
               "If it decides which rows a caller may see, mark it `#(secure)`: the source is then answered live, " +
               "unless each of its conditions compares a column of a database table, selected, renamed, grouped by or joined, " +
               "compared with `=`, `!=`, `<`, `<=`, `>`, `>=` or `in`.",
         },
      ]);
      expect(await answers("as_text")).toBe("stored");
      expect(await answers("plain")).toBe("stored");
   }, 60_000);

   it("protects a given that a gate of another file reads", async () => {
      await run(true);
      expect(await answers("away")).toBe("live");
   }, 60_000);
});
