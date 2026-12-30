// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A run of a version whose contract lacks an input that it reads: one that 0.30.x left
 * so, or whose table was away at its load. The run reads what is lacking, and that
 * alone, as a load does, and builds every table. What it cannot read fails it by name.
 * A version with a whole contract reads nothing. The last table says of each kind of file
 * what a run does, and which tables it leaves out and tells of in its log alone.
 */

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { logger } from "../../logger";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { buildEnvironmentMalloyConfig } from "../connections/connection";
import type { SavesJob } from "../compile/saves/whole_saves";

const KEY = ["env-1", "pkg", "1.0.0"] as const;
const FILES = {
   "orders.malloy": `source: orders is warehouse.table('orders') extend {
   #(rollup) grain=["region"]
   measure: revenue is amount.sum()
   #(materialize)
   view: by_customer is { group_by: customer_id; aggregate: revenue }
}
#(materialize)
source: wide is orders -> { select: * }`,
   "customers.malloy": `source: customers is warehouse.table('customers')
#(materialize)
source: people is customers -> { group_by: region; aggregate: n is count() }`,
};
const ALL = ["people", "rollup", "view", "wide"];
/** Of a table that Publisher named: which kind it is. */
const kindOf = (name: string) =>
   /__(rollup|view)(__|$)/.exec(name)?.[1] ?? name;
const READ_FOR_RUN = "A run read what the contract of its version lacks";

let stand: HeldServer;
/** What the load worker was asked for. */
let jobs: Partial<SavesJob>[];
const duckdb = (name: string) =>
   ({
      name,
      type: "duckdb",
      duckdbConnection: { setupSQL: "SELECT 1" },
   }) as never;
beforeEach(async () => {
   jobs = [];
   stand = await heldServer((makeSaves) => (request) => {
      jobs.push(request.job as SavesJob);
      return makeSaves(request);
   });
   await stand.server.publish(FILES);
});
afterEach(() => stand.close());

/** Has the store keep the version's contract as `publisher` left it, without `customers`. */
async function leftBy(publisher: string, says: object = {}) {
   const { server } = stand;
   const contract = await server.contract();
   const [row] = await server.environment.atStart().versions();
   const inputs = contract.inputs.filter(
      ({ handle }) => handle !== "customers",
   );
   expect(inputs).toHaveLength(contract.inputs.length - 1);
   await server.store.deleteVersionContract(...KEY);
   await server.store.putCapturedVersionContract(...KEY, {
      contentHash: row!.contentHash,
      contract: JSON.stringify({
         ...contract,
         needsTypes: undefined,
         holdsExtractInputs: undefined,
         ...says,
         capturedBy: { ...contract.capturedBy, publisher },
         inputs,
      }),
   });
}
const alter = async (...statements: string[]) => {
   const { warehouse, forgetSchemas } = stand.server;
   for (const sql of statements) await warehouse.runSQL(sql);
   forgetSchemas();
};
/** What a run of everything does, and what it said that it read. */
async function run() {
   const said = spyOn(logger, "info");
   jobs = [];
   try {
      const { status, built, failures } = await stand.server.build();
      return {
         status,
         built: built.map((table) => kindOf(table.split(" ")[0]!)).sort(),
         failures: failures.map((each) => JSON.parse(each)),
         read: (said.mock.calls as unknown[][]).flatMap(([message, about]) =>
            message === READ_FOR_RUN ? [about as object] : [],
         ),
      };
   } finally {
      said.mockRestore();
   }
}
/** What the last run says of its failure. */
async function lastError() {
   const store = stand.server.store as unknown as {
      listMaterializations(
         ...of: string[]
      ): Promise<{ error: string | null }[]>;
   };
   const [last] = await store.listMaterializations("env-1", "pkg");
   return last!.error;
}
const DONE = { status: "MANIFEST_FILE_READY", built: ALL, failures: [] };
const CUSTOMERS = {
   environmentName: "e1",
   packageName: "pkg",
   versionId: "1.0.0",
   inputs: [{ connectionName: "warehouse", handle: "customers" }],
   stillMissing: [],
};

it("reads nothing where the contract is whole", async () => {
   expect(await run()).toEqual({ ...DONE, read: [] });
   // One plans what the run builds, and one saves the models over the new tables.
   expect(jobs.map(({ paths, plansOnly }) => paths && plansOnly)).toEqual([
      true,
      undefined,
   ]);
}, 90_000);

it.each([
   ["0.30.0", {}],
   ["0.30.1", { holdsExtractInputs: true }],
   ["0.30.2", { holdsExtractInputs: true }],
   ["0.31.3", { holdsExtractInputs: true, needsTypes: true }],
])(
   "builds everything over a contract of %s that lacks one input of several",
   async (publisher, says) => {
      await leftBy(publisher, says);
      await stand.server.reload();
      expect(await run()).toEqual({ ...DONE, read: [CUSTOMERS] });
      // A start reads it once, and keeps it.
      await stand.restart();
      expect(await run()).toEqual({ ...DONE, read: [] });
   },
   90_000,
);

it("goes by what the contract holds, whatever the table has now", async () => {
   await leftBy("0.30.0");
   await alter("ALTER TABLE orders ADD COLUMN added INTEGER");
   await stand.server.reload();
   expect(await run()).toEqual({ ...DONE, read: [CUSTOMERS] });
   const { warehouse } = stand.server;
   const { rows } = await warehouse.runSQL(
      "SELECT table_name FROM information_schema.columns WHERE column_name = 'added'",
   );
   expect(rows).toEqual([{ table_name: "orders" }]);

   await alter("ALTER TABLE orders ALTER amount TYPE VARCHAR");
   const { failures, read } = await run();
   expect(read).toEqual([CUSTOMERS]);
   expect(failures.map(({ sourceName }) => kindOf(sourceName)).sort()).toEqual(
      ALL.filter((name) => name !== "people"),
   );
   for (const failure of failures) {
      expect(failure).toMatchObject({ code: "source_refused" });
   }
}, 90_000);

it("fails by name where what is lacking is still away, and builds everything once it is back", async () => {
   expect(await run()).toMatchObject(DONE);
   await leftBy("0.30.0");
   await alter("ALTER TABLE customers RENAME TO gone");
   for (const isRestarted of [true, false]) {
      if (isRestarted) await stand.restart();
      const { status, built } = await run();
      expect([status, built]).toEqual(["FAILED", []]);
      expect(await lastError()).toContain("customers.malloy");
   }
   await alter("ALTER TABLE gone RENAME TO customers");
   await stand.restart();
   expect(await run()).toMatchObject({ status: DONE.status, built: ALL });
}, 90_000);

it.each([
   [
      "alone",
      {},
      'Nothing is built, since there.malloy could not be compiled: connection "other" is not configured, or cannot be opened.',
   ],
   [
      "beside a table that is away",
      { "customers.malloy": FILES["customers.malloy"] },
      /customers\.malloy, there\.malloy reads.*Table "customers".* Also, connection "other" is not configured, or cannot be opened\.$/s,
   ],
])(
   "names a connection that the environment does not have, %s",
   async (_, files, said) => {
      await stand.close();
      stand = await heldServer(undefined, undefined, [duckdb("other")]);
      const { server, directory } = stand;
      const stored = (name: string, connection: string) =>
         `#(materialize)
source: ${name} is ${connection}.sql('SELECT 1 AS id') -> { select: id }`;
      await server.publish({
         "here.malloy": stored("here", "warehouse"),
         "there.malloy": stored("there", "other"),
         ...files,
      });
      await server.store.deleteVersionContract(...KEY);
      server.environment.updateConnections(
         buildEnvironmentMalloyConfig([duckdb("warehouse")], directory),
      );
      await stand.restart();
      expect(await run()).toMatchObject({ status: "FAILED", built: [] });
      const error = await lastError();
      if (typeof said === "string") expect(error).toBe(said);
      else expect(error).toMatch(said);
   },
   90_000,
);

type Contract = "whole" | "lacks an input";
type Moment = "as it was loaded" | "after a reload" | "after a restart";
/** What becomes of `customers.malloy` once the version is published. */
const BREAKS = {
   "still compiles": async () => {},
   "reads a table that is away": () =>
      alter("ALTER TABLE customers RENAME TO gone"),
   "reads a column that is gone": () =>
      alter("ALTER TABLE customers DROP COLUMN region"),
   "has a text that does not compile": async () => {
      const at = stand.server.environment.atStart();
      const [row] = await at.versions();
      const file = path.join(await at.folderOf(row!), "customers.malloy");
      fs.chmodSync(file, 0o644);
      fs.writeFileSync(
         file,
         FILES["customers.malloy"].replace("region", "no_field"),
      );
      // As a compiler that no longer takes it finds it: nothing saved of it is left.
      fs.rmSync(stand.directory, { recursive: true });
      fs.mkdirSync(stand.directory);
      await stand.restart();
   },
};
/** What the run that failed says of `customers.malloy`. */
const AWAY = /customers\.malloy reads could not be read.*Table "customers"/;
const NO_REGION = /customers\.malloy\nline 3: 'region' is not defined/;
const MOMENTS: Moment[] = [
   "as it was loaded",
   "after a reload",
   "after a restart",
];

/**
 * KNOWN: such a run succeeds, and names `people` in no list. The load says that the file
 * does not compile, and so do `/status` and the build plan's `omittedFiles`.
 */
const LEFT_OUT = "left out";
type Outcome = "all" | "others" | typeof LEFT_OUT | RegExp;

describe.each(MOMENTS)("a run of a version %s", (moment) => {
   const rows: [keyof typeof BREAKS, Contract, Outcome][] = [
      ["still compiles", "whole", "all"],
      ["still compiles", "lacks an input", "all"],
      ["reads a table that is away", "whole", "others"],
      ["reads a table that is away", "lacks an input", AWAY],
      ["reads a column that is gone", "whole", "others"],
      [
         "reads a column that is gone",
         "lacks an input",
         // The start has read the table without its column, and has kept that.
         moment === "after a restart" ? LEFT_OUT : NO_REGION,
      ],
      ["has a text that does not compile", "whole", LEFT_OUT],
      ["has a text that does not compile", "lacks an input", LEFT_OUT],
   ];
   it.each(rows)(
      "of which a file %s, and the contract is or %s: %s",
      async (file, contract, outcome) => {
         await BREAKS[file]();
         if (contract !== "whole") {
            await leftBy("0.31.3", {
               holdsExtractInputs: true,
               needsTypes: true,
            });
         }
         if (moment === "after a reload") await stand.server.reload();
         if (moment === "after a restart") await stand.restart();
         const warned = spyOn(logger, "warn");
         const { status, built, failures } = await run();
         const files = (warned.mock.calls as unknown[][]).flatMap(
            ([message, about]) =>
               message === "Not built: files of a version that do not compile"
                  ? (about as { files: string[] }).files
                  : [],
         );
         warned.mockRestore();
         expect(files).toEqual(
            outcome === LEFT_OUT ? ["customers.malloy"] : [],
         );
         const reported = failures.map(({ sourceName }) => kindOf(sourceName));
         if (outcome instanceof RegExp) {
            expect([status, built, reported]).toEqual(["FAILED", [], []]);
            expect(await lastError()).toMatch(outcome);
            return;
         }
         expect(status).toBe("MANIFEST_FILE_READY");
         expect(built).toEqual(
            outcome === "all" ? ALL : ALL.filter((name) => name !== "people"),
         );
         expect(reported).toEqual(outcome === "others" ? ["people"] : []);
      },
      90_000,
   );
});
