// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

/**
 * The materialization summary after real builds: a source that built reads
 * `built` and `serves`, one whose build failed reads `failed` and `live` with
 * its reason named package-relative, a source off the published surface is
 * counted on `/status` but never named, and a run in which every source
 * failed records its failures too. Covers both places a run records its
 * outcome on the package (a committed run, and a run that built nothing).
 */

import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import {
   spawnServer,
   type SpawnedServer,
   writeSourcePackage,
} from "../../harness/spawn_server";
import { pollFor, TERMINAL_STATUSES } from "../materialization/polling";

setDefaultTimeout(200_000);

const ENV = "states-env";
const BAD_SQL = `duckdb.sql("select (case when x > 0 then error('boom') else 1 end)::int as id from (select 1 as x)")`;
const MIXED = `##! experimental.persistence
#(materialize) name="good_t"
source: good is duckdb.sql("select 1 as id") -> { select: * }

#(materialize) name="bad_t"
source: bad is ${BAD_SQL} -> { select: * }

#(materialize) name="hidden_secret_t"
source: hidden_secret_rollup is duckdb.sql("select 2 as id") -> { select: * }
`;
const MIXED_INDEX = `import { good, bad } from "orders.malloy"
export { good, bad }
`;
const ALL_BAD = `##! experimental.persistence
#(materialize) name="only_bad_t"
source: only_bad is ${BAD_SQL} -> { select: * }
`;

interface Item {
   name: string;
   sourceID: string;
   state: string;
   serves: string;
   reason?: string;
   message?: string;
}
interface Digest {
   counts: Record<string, number>;
   hiddenNotServed: number;
   notServed: Item[];
}

describe("the materialization summary after real builds", () => {
   let server: SpawnedServer;
   const cleanups: (() => void)[] = [];
   const packageDirs: string[] = [];
   const api = (pkg: string) =>
      `${server.baseUrl}/api/v0/environments/${ENV}/packages/${pkg}`;

   async function build(pkg: string): Promise<string> {
      const created = (await (
         await fetch(`${api(pkg)}/materializations`, {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: "{}",
         })
      ).json()) as { id: string };
      const run = await pollFor(
         async () =>
            (await (
               await fetch(`${api(pkg)}/materializations/${created.id}`)
            ).json()) as { status: string },
         (m) => TERMINAL_STATUSES.includes(m.status),
         `the ${pkg} run did not settle`,
         120_000,
      );
      return run.status;
   }

   async function digestOf(pkg: string): Promise<Digest | undefined> {
      const body = (await (
         await fetch(`${server.baseUrl}/api/v0/status`)
      ).json()) as {
         environments: {
            name: string;
            packages?: { name: string; materializationDigest?: Digest }[];
         }[];
      };
      return body.environments
         .find((e) => e.name === ENV)
         ?.packages?.find((p) => p.name === pkg)?.materializationDigest;
   }

   beforeAll(async () => {
      const mixed = writeSourcePackage("mixed", {
         "orders.malloy": MIXED,
         "index.malloy": MIXED_INDEX,
      });
      const allBad = writeSourcePackage("allbad", { "orders.malloy": ALL_BAD });
      cleanups.push(mixed.cleanup, allBad.cleanup);
      packageDirs.push(mixed.dir, allBad.dir);
      server = await spawnServer({
         config: {
            frozenConfig: false,
            environments: [
               {
                  name: ENV,
                  packages: [
                     { name: "mixed", location: mixed.dir },
                     { name: "allbad", location: allBad.dir },
                  ],
                  connections: [],
               },
            ],
         },
      });
      await server.waitUntilServing();
   });

   afterAll(async () => {
      await server?.stop();
      for (const cleanup of cleanups) cleanup();
   });

   it("reads built, failed and hidden items on /status after a partial build", async () => {
      expect(await build("mixed")).toBe("MANIFEST_FILE_READY");
      const digest = await digestOf("mixed");
      expect(digest?.counts).toMatchObject({ built: 2, failed: 1 });
      // `good` built and serves, so it is not listed; `bad` is; the hidden
      // source built too, and would be counted, not named, if it were not.
      expect(digest?.notServed).toEqual([
         expect.objectContaining({
            name: "bad",
            sourceID: "bad@orders.malloy",
            state: "failed",
            serves: "live",
            reason: "build_failed",
         }),
      ]);
      expect(JSON.stringify(digest)).not.toContain("hidden_secret");
      expect(JSON.stringify(digest)).not.toContain("file://");
   });

   it("answers each row on a reload, the failure named without server paths", async () => {
      const body = (await (
         await fetch(`${api("mixed")}?reload=true`)
      ).json()) as {
         materializationSummary?: { items: Item[] };
      };
      const byName = Object.fromEntries(
         (body.materializationSummary?.items ?? []).map((i) => [i.name, i]),
      );
      expect(byName.good).toMatchObject({ state: "built", serves: "serves" });
      // A published version answers a reload unchanged, so it keeps the
      // record of the failed build; its reason is the driver's, cleaned.
      expect(byName.bad).toMatchObject({
         state: "failed",
         serves: "live",
         reason: "build_failed",
         message: "The last build of it failed: Invalid Input Error: boom",
      });
      const text = JSON.stringify(body.materializationSummary);
      for (const dir of packageDirs) expect(text).not.toContain(dir);
      expect(text).not.toContain("file://");
   });

   it("records the failures of a run that built nothing", async () => {
      expect(await build("allbad")).toBe("FAILED");
      const digest = await digestOf("allbad");
      expect(digest?.counts).toMatchObject({ failed: 1, built: 0 });
      const item = digest?.notServed[0];
      expect(item).toMatchObject({
         name: "only_bad",
         state: "failed",
         serves: "live",
         reason: "build_failed",
      });
   });
});
