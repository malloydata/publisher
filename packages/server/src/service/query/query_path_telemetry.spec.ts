// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What the query path logs: the package under its own field, a caller's
 * query by its length and never its text, and a row-level gate that cannot
 * attach at the default level, since it denies every query of the gate.
 */
import {
   afterAll,
   afterEach,
   beforeAll,
   describe,
   expect,
   it,
   spyOn,
} from "bun:test";
import { logger } from "../../logger";
import {
   PackageLoadPool,
   __setPackageLoadPoolForTests,
} from "../package/load/package_load_pool";
import {
   loadTempPackage,
   type LoadedTempPackage,
} from "../../test_helpers/temp_package";
import { unrecordedAudit } from "../governance/access_record";
import { QueryGovernor } from "../governance/query_governor";
import { QueryPrivileges } from "./model_query_request";
import { ModelServing } from "./model_serving";
import { mapRunError } from "./query_execution";

beforeAll(async () => {
   await __setPackageLoadPoolForTests(new PackageLoadPool(1));
});
afterAll(async () => {
   await __setPackageLoadPoolForTests(null);
});

let temp: LoadedTempPackage | undefined;
afterEach(async () => {
   await temp?.cleanup();
   temp = undefined;
});

/** The metadata of every call to `method` whose message is `message`. */
function metaOf(
   spy: { mock: { calls: unknown[][] } },
   message: string,
): Record<string, unknown>[] {
   return spy.mock.calls
      .filter(([m]) => m === message)
      .map(([, meta]) => meta as Record<string, unknown>);
}

const SECRET = "4111-1111-1111-1111";

describe("the query path's logs", () => {
   it("name a rejected given's package as the package, not the environment", () => {
      const debug = spyOn(logger, "debug");
      try {
         expect(() =>
            mapRunError(
               Object.assign(new Error("bad given"), {
                  code: "runtime-given-type-mismatch",
               }),
               {
                  packageName: "sales",
                  modelPath: "m.malloy",
                  failurePrefix: "Query execution failed",
                  passThrough: [],
               } as never,
            ),
         ).toThrow("bad given");
         const [meta] = metaOf(debug, "Rejected client-supplied given");
         expect(meta.packageName).toBe("sales");
         expect(meta).not.toHaveProperty("environmentName");
      } finally {
         debug.mockRestore();
      }
   });

   it("log a query that could not be prepared by its length, never its text", () => {
      const warn = spyOn(logger, "warn");
      try {
         const serving = new ModelServing({
            packageName: "sales",
            modelPath: "m.malloy",
         } as never);
         const query = `run: t -> { where: card = '${SECRET}' }`;
         (
            serving as unknown as {
               preparationError(ctx: unknown, error: unknown): Error;
            }
         ).preparationError(
            { request: { query } },
            new Error("not a Malloy error"),
         );
         const [meta] = metaOf(warn, "Query parsing error");
         expect(meta.queryLength).toBe(query.length);
         expect(JSON.stringify(meta)).not.toContain(SECRET);
      } finally {
         warn.mockRestore();
      }
   });

   it("log a query that failed as it ran by its length, never its text", async () => {
      temp = await loadTempPackage({
         "m.malloy": `source: t is duckdb.sql("select 1 as x") extend {
  dimension: boom is error!number('boom')
}
`,
      });
      const error = spyOn(logger, "error");
      try {
         const query = `run: t -> { where: x != '${SECRET}'::number group_by: boom }`;
         await expect(
            temp.pkg
               .getModel("m.malloy")!
               .runQuery(unrecordedAudit(), { query }, QueryPrivileges.of({})),
         ).rejects.toThrow();
         const [meta] = metaOf(error, "Query execution error");
         expect(meta).toBeDefined();
         expect(meta.queryLength).toBe(query.length);
         expect(JSON.stringify(meta)).not.toContain(SECRET);
      } finally {
         error.mockRestore();
      }
   });

   it("warn when a row-level gate cannot attach, since it denies every query of the gate", async () => {
      temp = await loadTempPackage({
         "m.malloy": `##! experimental { givens }
given: GROUPS :: string[]
#(access_filter) org in $GROUPS
source: orders is duckdb.sql("select 1 as id, 'acme' as org")
`,
      });
      const attach = spyOn(
         QueryGovernor.prototype as unknown as {
            getOrBuildGraftedMaterializer: () => never;
         },
         "getOrBuildGraftedMaterializer",
      ).mockImplementation(() => {
         throw new Error("graft failed");
      });
      const warn = spyOn(logger, "warn");
      try {
         await expect(
            temp.pkg.getModel("m.malloy")!.runQuery(
               unrecordedAudit(),
               {
                  query: "run: orders -> { group_by: org }",
                  givens: { GROUPS: ["acme"] },
               },
               QueryPrivileges.of({}),
            ),
         ).rejects.toThrow();
         const [meta] = metaOf(
            warn,
            "Row-level authorize attach failed; denying",
         );
         expect(meta).toMatchObject({
            modelPath: "m.malloy",
            error: "graft failed",
         });
      } finally {
         warn.mockRestore();
         attach.mockRestore();
      }
   });
});
