// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What the build plan says after a run that went without a file. A host retires a table
 * whose source is in no list of the plan, so each source that leaves `sources` has to be
 * covered: by name, or by an `omittedFiles` entry whose `file` is what stands after the
 * `@` of its sourceID. That holds for a file whose text does not compile, and for one
 * that reads a table or a connection that is away. The run lists the file too, under the
 * same names, and says whether trying again can help.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import type { components } from "../../api";
import type { SourceFailure } from "../materialization/domain/types";
import type { ResourceRepository } from "../../storage/DatabaseInterface";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { CONTRACT_TABLES } from "../../test_helpers/contract_server";
import { omittedInRun } from "../materialization/run/omitted_in_run";
import { contractWithout, editVersion } from "../../test_helpers/left_out";
import { buildEnvironmentMalloyConfig } from "../connections/connection";
import { compileURL } from "../core/compile_root";
import { parseSourceID } from "../core/source_identity";

type BuildPlan = components["schemas"]["BuildPlan"];

const LOST = "models/people.malloy";
const duckdb = (name: string) =>
   ({
      name,
      type: "duckdb",
      duckdbConnection: { setupSQL: "SELECT 1" },
   }) as never;
/** One stored table of each kind that a source file declares, over `from`. */
const declares = (from: string) => `source: customers is ${from} extend {
   #(rollup) grain=["region"]
   measure: n is count()
   #(materialize)
   view: by_name is { group_by: name }
}
#(materialize)
source: people is customers -> { group_by: region; aggregate: n }`;
const WIDE = `#(materialize)
source: wide is warehouse.table('orders') -> { select: * }`;

let stand: HeldServer;
beforeEach(async () => {
   stand = await heldServer(undefined, undefined, [duckdb("other")]);
});
afterEach(() => stand.close());

const alter = async (sql: string) => {
   await stand.server.warehouse.runSQL(sql);
   stand.server.forgetSchemas();
};
const planNow = async (): Promise<BuildPlan> => {
   const pkg = await stand.server.loaded();
   // An edit of the connections has it made again.
   await pkg.whenBuildPlanCurrent();
   return pkg.getBuildPlan();
};
const fileOf = (sourceID: string) => parseSourceID(sourceID)!.url;
/** The sources of `before` that `plan` lost without a word. */
const silentlyLost = (before: BuildPlan, plan: BuildPlan) => {
   const named = new Set([
      ...Object.keys(plan.sources),
      ...Object.keys(plan.refusedSources ?? {}),
      ...plan.omittedSources!.map(({ sourceID }) => sourceID),
   ]);
   const files = new Set(plan.omittedFiles!.map(({ file }) => file));
   return Object.keys(before.sources).filter(
      (id) => !named.has(id) && !files.has(fileOf(id)),
   );
};
const lastRun = async () => {
   const store = stand.server.store as unknown as ResourceRepository;
   const [run] = await store.listMaterializations("env-1", "pkg");
   const { failures = {} } = (run!.manifest ?? {}) as {
      failures?: Record<string, SourceFailure>;
   };
   return { ...run!, failed: Object.values(failures) };
};

const OVER_TABLE = declares("warehouse.table('customers')");
const CAUSES: Record<string, { text: string; happens(): Promise<void> }> = {
   "reads a table that is away": {
      text: OVER_TABLE,
      happens: async () => {
         await contractWithout(stand, "customers");
         await alter("ALTER TABLE customers RENAME TO gone");
      },
   },
   "reads a column that is gone": {
      text: OVER_TABLE,
      happens: async () => {
         await contractWithout(stand, "customers");
         await alter("ALTER TABLE customers DROP COLUMN region");
      },
   },
   "reads a connection that is away": {
      text: declares(
         "other.sql(\"SELECT 1 AS id, 'a' AS name, 'b' AS region\")",
      ),
      happens: async () => {
         const { server, directory } = stand;
         const { inputs } = await server.contract();
         const read = inputs.find((each) => each.connectionName === "other");
         await contractWithout(stand, read!.handle);
         server.environment.updateConnections(
            buildEnvironmentMalloyConfig([duckdb("warehouse")], directory),
         );
         // The edit opens an empty warehouse: it gets its tables again.
         const { environment } = server;
         const opened = await environment.getMalloyConnection("warehouse");
         for (const sql of Object.values(CONTRACT_TABLES)) {
            await (opened as unknown as typeof server.warehouse).runSQL(sql);
         }
      },
   },
   "has a text that does not compile": {
      text: OVER_TABLE,
      happens: () =>
         editVersion(stand, {
            [LOST]: (text) => `${text}\nsource: broken is no_such_source`,
         }),
   },
};

/** What a run records of the file. Nothing was at fault in it where it can be tried again. */
const listed = (cause: string) => [
   {
      file: LOST,
      reason: "model_refused",
      retryable: [
         "reads a table that is away",
         "reads a connection that is away",
      ].includes(cause),
   },
];

/**
 * Until the version is loaded again, the plan in force has the file's sources. An edit
 * of the connections has the plan made again at once.
 */
const STAYS_IN_PLAN = [
   "reads a table that is away",
   "reads a column that is gone",
];

describe.each(Object.keys(CAUSES))("a file that %s", (cause) => {
   const { text, happens } = CAUSES[cause]!;

   it("is named in the plan, with its generated files, just after the run that went without it", async () => {
      await stand.server.publish({ [LOST]: text, "wide.malloy": WIDE });
      const before = await planNow();
      const lost = Object.keys(before.sources).filter(
         (id) => parseSourceID(id)!.name !== "wide",
      );
      const { href } = compileURL(LOST);
      expect(href).toEndWith("/models/people.malloy");
      // A host matches on these: the model's path, a dot, and the suffix.
      const files = [
         href,
         `${href}.persist-view.malloy`,
         `${href}.preaggregate.malloy`,
      ];
      expect([...new Set(lost.map(fileOf))].sort()).toEqual(files);

      await happens();
      // Until the version is loaded again, the plan has them as before; or, made again
      // for an edit of the connections, it names each by the same sourceID.
      const plan = await planNow();
      if (STAYS_IN_PLAN.includes(cause)) {
         expect(Object.keys(plan.sources)).toEqual(Object.keys(before.sources));
      } else if (cause === "reads a connection that is away") {
         const omitted = plan.omittedSources!;
         expect(omitted).toEqual(
            lost.toSorted().map((sourceID) => ({
               sourceID,
               reason: "projection_failed",
            })),
         );
         // A host matches on the name, which a run's list keeps too.
         const names = lost.toSorted().map((id) => before.sources[id]!.name);
         expect(omitted.map(({ sourceID }) => sourceID.split("@")[0])).toEqual(
            names,
         );
         expect(omittedInRun([], plan).omittedSources).toEqual(
            names.map((name, i) => ({
               sourceID: `${name}@${lost.toSorted()[i]!.split("/version/")[1]}`,
               reason: "projection_failed",
            })),
         );
      }
      for (const isRestarted of [false, true]) {
         if (isRestarted) await stand.restart();
         await stand.server.build();
         const { status, error, metadata } = await lastRun();
         expect([status, error]).toEqual(["MANIFEST_FILE_READY", null]);
         expect(metadata).toMatchObject({ omittedFiles: listed(cause) });
         expect(silentlyLost(before, await planNow())).toEqual([]);
      }
      const { sources, omittedFiles } = await planNow();
      expect(Object.keys(sources).map((id) => parseSourceID(id)!.name)).toEqual(
         ["wide"],
      );
      expect(omittedFiles).toEqual(
         files.map((file) => ({ file, reason: "model_refused" })),
      );
   }, 120_000);

   it("is listed by the run that fails since no other file declares a stored table", async () => {
      await stand.server.publish({ [LOST]: text });
      await happens();
      await stand.server.build();
      const { status, metadata } = await lastRun();
      expect(status).toBe("FAILED");
      const omittedFiles = listed(cause);
      expect(metadata).toMatchObject({
         omittedFiles,
         errorRetryable: omittedFiles[0]!.retryable,
      });
   }, 120_000);

   it.each([
      ["READY", ["wide"], "MANIFEST_FILE_READY"],
      ["FAILED", [], "FAILED"],
   ] as const)(
      "fails each instruction for a source of it, in a run that ends %s",
      async (_, others, ends) => {
         await stand.server.publish({ [LOST]: text, "wide.malloy": WIDE });
         const { sources } = await planNow();
         const asked = Object.entries(sources).filter(
            ([, { name }]) =>
               name !== "wide" || (others as readonly string[]).includes(name),
         );
         const instructed = (isNamed: boolean) =>
            stand.server.build(undefined, {
               buildInstructions: asked.map(
                  ([sourceID, { name, sourceEntityId }], i) => ({
                     ...(isNamed && { sourceID }),
                     sourceEntityId,
                     materializedTableId: name,
                     physicalTableName: `host_${i}`,
                     generation: 1,
                     realization: "COPY",
                  }),
               ),
            });
         await happens();
         const lost = asked.filter(([, { name }]) => name !== "wide");
         // While the plan in force still has them, as a host read it.
         const isInPlan = Object.keys((await planNow()).sources).some((id) =>
            lost.some(([sourceID]) => sourceID === id),
         );
         expect(isInPlan).toBe(STAYS_IN_PLAN.includes(cause));
         for (const isNamed of isInPlan ? [false, true] : []) {
            await instructed(isNamed);
            const { status, failed, metadata } = await lastRun();
            expect(status).toBe(ends);
            expect(metadata).toMatchObject({ omittedFiles: listed(cause) });
            const { retryable } = listed(cause)[0]!;
            expect(failed.map((f) => f.retryable)).toEqual(
               lost.map(() => retryable),
            );
            if (ends === "FAILED") {
               expect(metadata).toMatchObject({ errorRetryable: retryable });
            }
            expect(
               failed.map((f) => [f.materializedTableId, f.code]).sort(),
            ).toEqual(
               lost
                  .map(([, { name }]) => [name, "instruction_unresolved"])
                  .sort(),
            );
         }
         // Once the plan names the file instead, no run starts for what it lost.
         const { id } = isInPlan ? await lastRun() : { id: undefined };
         await stand.restart();
         expect((await planNow()).omittedFiles).not.toEqual([]);
         for (const isNamed of [false, true]) {
            await expect(instructed(isNamed)).rejects.toThrow(
               /unknown sourceEntityId .* The plan may have changed since it was read\. Read it again/,
            );
         }
         const store = stand.server.store as unknown as ResourceRepository;
         const [last] = await store.listMaterializations("env-1", "pkg");
         expect(last?.id === id).toBe(true);
      },
      120_000,
   );
});
