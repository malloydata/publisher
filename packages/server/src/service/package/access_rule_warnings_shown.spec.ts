// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The warnings of a package's access rules are for its author and its
 * operator: a read of a published version leaves them out and says so with a
 * value that does not depend on whether there are any; the answers to a
 * publish and a bind, and the server's log, carry them.
 */

import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { logger } from "../../logger";
import { linesMentioning } from "../../test_helpers/log_lines";
import { installSettings } from "../../test_helpers/settings_env";
import { writePackageFiles } from "../../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../test_helpers/temp_storage";
import { parsePackageName, VersionRef } from "../core/identity";
import { Environment } from "../environment/environment";
import { __setPackageLoadPoolForTests } from "./load/package_load_pool";

/** The codes of service/materialization/access_warnings.ts, and no other. */
const ACCESS_RULE_WARNING_CODES = new Set([
   "access-rule-answers-live",
   "access-rule-over-extract",
   "given-may-be-access-rule",
]);
const ENV_ID = "env-1";
const VERSION = VersionRef.of("1.0.0");
const RULED = {
   "model.malloy": `##! experimental.givens
given: ONE :: string
given: ORG :: string
source: t is warehouse.table('t')
#(access_filter) gate = $ONE
#(materialize)
source: computed is t -> { group_by: org; aggregate: m is n.sum() } -> { select: gate is concat(org, ''), m } extend { measure: total is m.sum() }
#(materialize)
source: as_text is t extend { where: org::string = $ORG measure: total is n.sum() }`,
};
const PLAIN = {
   "model.malloy": `source: t is warehouse.table('t')
#(materialize)
source: totals is t -> { group_by: org; aggregate: m is n.sum() }`,
};

describe("the warnings of a package's access rules", () => {
   let restore: () => void;
   let held: Awaited<ReturnType<typeof openTempStorage>>;
   let env: Environment;

   const publish = async (name: string, files: Record<string, string>) => {
      const location = path.join(held.root, `sources-${name}`);
      writePackageFiles(location, files, {
         manifest: {
            name,
            version: "1.0.0",
            materialization: { scope: "package" },
         },
      });
      await env
         .getVersionService()!
         .publish(
            name,
            (staging) => fs.promises.cp(location, staging, { recursive: true }),
            { sourceLocation: location, promotion: "on-publish" },
         );
   };
   const loaded = (name: string) =>
      env.getPackage(parsePackageName(name), false, { versionId: VERSION });
   const codesOf = (warnings: readonly { code?: string }[] = []) =>
      warnings
         .map(({ code }) => code)
         .filter((code) => ACCESS_RULE_WARNING_CODES.has(code ?? ""))
         .sort();

   beforeAll(async () => {
      restore = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }).restore;
      await __setPackageLoadPoolForTests(null);
      held = await openTempStorage("access-shown-", { id: ENV_ID, name: "e" });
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
      const warehouse = await env.getMalloyConnection("warehouse");
      await warehouse.runSQL("CREATE TABLE t (org varchar, n int)");
   }, 60_000);

   afterAll(async () => {
      await env?.closeAllConnections().catch(() => undefined);
      await disposeTempStorage(held);
      restore();
      await __setPackageLoadPoolForTests(null);
   });

   it("are left out of a package's metadata unless they are asked for, and nothing else is", async () => {
      await publish("ruled", RULED);
      const pkg = await loaded("ruled");
      const read = pkg.getPackageMetadata();
      const whole = pkg.getPackageMetadata({ accessRuleWarnings: true });
      expect(codesOf(whole.warnings)).toEqual([
         "access-rule-answers-live",
         "given-may-be-access-rule",
      ]);
      expect(codesOf(read.warnings)).toEqual([]);
      expect(read.warnings ?? []).toEqual(
         (whole.warnings ?? []).filter(
            ({ code }) => !ACCESS_RULE_WARNING_CODES.has(code ?? ""),
         ),
      );
      expect(read.accessRuleWarnings).toBe("withheld");
      expect(whole.accessRuleWarnings).toBe("included");
   }, 60_000);

   it("says the same of a package that has none", async () => {
      await publish("plain", PLAIN);
      const pkg = await loaded("plain");
      expect(pkg.getPackageMetadata().accessRuleWarnings).toBe("withheld");
      expect(
         codesOf(pkg.getPackageMetadata({ accessRuleWarnings: true }).warnings),
      ).toEqual([]);
      // No code of the three is anywhere in the answer.
      const ruled = (await loaded("ruled")).getPackageMetadata();
      expect(JSON.stringify(ruled)).not.toMatch(/access-rule|access_rule/);
      expect(JSON.stringify(ruled)).not.toContain("given-may-be");
   }, 60_000);

   it("are in what the environment answers a publish and a bind with, and not in what it answers a read with", async () => {
      const pkg = await loaded("ruled");
      const read = await env.describePackage(pkg);
      expect(codesOf(read.warnings)).toEqual([]);
      expect(read.accessRuleWarnings).toBe("withheld");
      const answered = await env.describePackage(pkg, { forAuthor: true });
      expect(codesOf(answered.warnings)).toHaveLength(2);
      expect(answered.accessRuleWarnings).toBe("included");
      expect(env.metadataForRead(pkg).accessRuleWarnings).toBe("withheld");
      for (const listed of await env.listPackages()) {
         expect(codesOf(listed.warnings)).toEqual([]);
      }
      const checked = await env.listPackages({ accessRuleWarnings: true });
      expect(checked.flatMap(({ warnings }) => codesOf(warnings))).toHaveLength(
         2,
      );
   }, 60_000);

   it("are not logged again while a version's are the same", async () => {
      const pkg = await loaded("ruled");
      const warned = spyOn(logger, "warn");
      try {
         // Its load wrote them: a later load or bind that finds the same writes nothing.
         env.logAccessRuleWarnings(pkg);
         env.logAccessRuleWarnings(pkg);
         pkg.getPackageMetadata({ accessRuleWarnings: true });
         expect(linesMentioning(warned, "A warning of an access rule")).toEqual(
            [],
         );
      } finally {
         warned.mockRestore();
      }
   }, 60_000);

   it("are logged when a version loads, for an operator whom no answer reaches", async () => {
      const warned = spyOn(logger, "warn");
      try {
         await publish("logged-at-load", RULED);
         await loaded("logged-at-load");
         await loaded("logged-at-load");
         const lines = linesMentioning(warned, "logged-at-load").filter(
            ([message]) =>
               message === "A warning of an access rule of a package",
         );
         expect(
            lines.map(([, fields]) => {
               const { code, subject, versionId } = fields as Record<
                  string,
                  unknown
               >;
               return { code, subject, versionId };
            }),
         ).toEqual([
            {
               code: "given-may-be-access-rule",
               subject: "as_text",
               versionId: "1.0.0",
            },
            {
               code: "access-rule-answers-live",
               subject: "computed",
               versionId: "1.0.0",
            },
         ]);
      } finally {
         warned.mockRestore();
      }
   }, 60_000);
});
