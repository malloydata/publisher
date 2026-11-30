// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { randomUUID } from "crypto";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { describe, expect, it } from "bun:test";
import {
   createModelRuntime,
   makeHydrationRuntime,
   toMalloyConfig,
} from "../../model_runtime";
import { packageFiles } from "../text/package_files";
import {
   registerDestinationGeneration,
   servedCopyMeteredSource,
} from "../../served_copy_metering";
import { servedCopyAlias, servedCopyConfig } from "./served_copy_config";
import type { FieldClassification } from "../../classification";
import type { Binding } from "../domain/binding";
import {
   materializedReadPlan,
   ServedCopyServe,
   staleOnChain,
   storedColumnNotes,
} from "./served_copy_serve";

const classified = (c: Partial<FieldClassification>): FieldClassification =>
   ({ declared: [], classifications: [], ...c }) as FieldClassification;
const field = (...notes: string[]) => ({
   annotations: { notes: notes.map((text) => ({ text })) },
});

/**
 * A DuckDB of its own: an in-memory instance is shared by name and options
 * across a test run, so a fixed one would meet another spec's tables.
 */
function ownDuckDB(name: string): DuckDBConnection {
   return new DuckDBConnection({
      name,
      databasePath: ":memory:",
      workingDirectory: ".",
      tempDirectory: path.join(os.tmpdir(), `metering-duckdb-${randomUUID()}`),
   });
}

describe("storedColumnNotes", () => {
   it("keeps a field's own notes, a declared class among them", () => {
      expect(
         storedColumnNotes(
            field('#(classification) "pii"', "# currency"),
            classified({ declared: ["pii"], classifications: ["pii"] }),
         ),
      ).toEqual(['#(classification) "pii"', "# currency"]);
   });

   it("declares an inferred class, since the column has no expression to infer it from", () => {
      expect(
         storedColumnNotes(
            field('#(doc) "shouted"'),
            classified({ classifications: ["pii", 'a"b'] }),
         ),
      ).toEqual(['#(doc) "shouted"', '#(classification) ["pii", "a\\"b"]']);
   });

   it("adds nothing for an unclassified or malformed field", () => {
      expect(storedColumnNotes(field(), classified({}))).toEqual([]);
      expect(storedColumnNotes(undefined, undefined)).toEqual([]);
      expect(
         storedColumnNotes(
            field("#(classification) bad"),
            classified({ malformed: "is malformed", classifications: ["x"] }),
         ),
      ).toEqual(["#(classification) bad"]);
   });
});

describe("staleOnChain", () => {
   const stale = (sourceIDs: string[]) => ({ sourceIDs }) as unknown as Binding;
   it("is a stale table storing a source on the queried source's chain", () => {
      expect(staleOnChain([stale(["base"])], ["daily", "base"])).toBe(true);
   });
   it("is not a stale table off the chain, or none at all", () => {
      expect(staleOnChain([stale(["other"])], ["daily", "base"])).toBe(false);
      expect(staleOnChain([], ["daily"])).toBe(false);
   });
});

describe("materializedReadPlan", () => {
   const def = {
      queryTimezone: undefined,
      fields: [
         { name: "id", type: "number" },
         { name: "amt", type: "number" },
         { name: "flag", type: "boolean" },
         { name: "raw_d", as: "d", type: "date" },
         { name: "ts", type: "timestamp" },
         { name: "total", type: "number", expressionType: "aggregate" },
         { name: "c", type: "record", join: "one" },
      ],
   };

   it("reads each drifted column as live types its field: a faithful cast, else left out", () => {
      const plan = materializedReadPlan(
         [
            { name: "id", type: "BIGINT" },
            { name: "amt", type: "VARCHAR" },
            { name: "flag", type: "INTEGER" },
            { name: "d", type: "TIMESTAMP" },
            { name: "ts", type: "TIMESTAMP WITH TIME ZONE" },
         ],
         def,
      );
      expect(plan.casts).toEqual([
         { column: "flag", castTo: "BOOLEAN" },
         { column: "d", castTo: "DATE" },
      ]);
      expect(plan.leftOut.map((m) => [m.column, m.storedType])).toEqual([
         ["amt", "VARCHAR"],
      ]);
   });

   it("checks no column that names a measure or a join, or no field at all", () => {
      const plan = materializedReadPlan(
         [
            { name: "total", type: "VARCHAR" },
            { name: "c", type: "VARCHAR" },
            { name: "c__fee", type: "VARCHAR" },
         ],
         def,
      );
      expect(plan.mismatches).toEqual([]);
   });
});

describe("ServedCopyServe: a compile that fails", () => {
   it("rejects to its callers and leaves no rejection unhandled", async () => {
      const serve = new ServedCopyServe({
         modelPath: () => "m.malloy",
         modelDef: () => ({}),
         serveDestinationConfig: () => undefined,
      } as never);
      const failure = new Error("compile failed");
      (serve as unknown as { compile: () => Promise<never> }).compile = () =>
         Promise.reject(failure);
      const pinned = {
         snapshot: { bindings: [] },
         fresh: [],
         asOf: new Date(0),
      } as never;
      const unhandled: unknown[] = [];
      const listener = (reason: unknown) => unhandled.push(reason);
      process.on("unhandledRejection", listener);
      try {
         // Two callers join the same compile; each sees its rejection.
         const results = await Promise.allSettled([
            serve.compiledModelDef(pinned),
            serve.compiledModelDef(pinned),
         ]);
         expect(results).toEqual([
            { status: "rejected", reason: failure },
            { status: "rejected", reason: failure },
         ]);
         // A later caller starts a fresh compile, not a settled failure.
         await expect(serve.compiledModelDef(pinned)).rejects.toBe(failure);
         await new Promise((r) => setTimeout(r, 20));
         expect(unhandled).toEqual([]);
      } finally {
         process.off("unhandledRejection", listener);
      }
   });
});

describe("a served copy's runtime keeps the connections metering binds", () => {
   // Statement metering finds the destination generation a served-copy
   // statement runs on through the connections its runnable's Runtime holds
   // (query_execution.ts `boundSource`), so every way the serve path builds
   // that Runtime must run with the served copy's own lookup: a Runtime given
   // other `connections:`, or a config wrapped again after `servedCopyConfig`,
   // would meter a read under the environment's current list instead.
   it("resolves through servedCopyMeteredSource for each way the serve path loads it", async () => {
      const alias = servedCopyAlias("credible");
      const expected = { connection: "credible", catalog: "legacy" };
      const destination = ownDuckDB("credible");
      const packageDuckDB = ownDuckDB("duckdb");
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "served-metering-"));
      try {
         await destination.runSQL(
            "CREATE TABLE stored AS SELECT * FROM (VALUES (1), (2)) AS v(x)",
         );
         fs.writeFileSync(
            path.join(dir, "m.malloy"),
            `source: s is ${alias}.table('stored')\n`,
         );
         const destinations = toMalloyConfig(
            new Map([["credible", destination]]),
         );
         registerDestinationGeneration(
            destinations,
            new Map([["credible", expected]]),
         );
         const served = servedCopyConfig(
            new Map([["duckdb", packageDuckDB]]),
            destinations,
            new Set(["credible"]),
            new Set(["credible"]),
         );

         // The serve path's own loader (passLoader), and a runnable it
         // compiles: the object `boundSource` reads.
         const { runtime, materializer } = await packageFiles(
            dir,
            "m.malloy",
            served,
         ).loadModel();
         expect(servedCopyMeteredSource(runtime.connections, alias)).toEqual(
            expected,
         );
         const runnable = materializer.loadQuery("run: s -> { select: x }");
         const prepared = await runnable.getPreparedResult();
         expect(prepared.connectionName).toBe(alias);
         const runnableConnections = (
            runnable as unknown as { runtime: { connections: object } }
         ).runtime.connections;
         expect(
            servedCopyMeteredSource(
               runnableConnections,
               prepared.connectionName,
            ),
         ).toEqual(expected);

         // A runtime made directly, and one hydrated from a model compiled
         // on the load worker.
         const direct = await createModelRuntime(dir, "m.malloy", served);
         expect(
            servedCopyMeteredSource(direct.runtime.connections, alias),
         ).toEqual(expected);
         expect(
            servedCopyMeteredSource(
               makeHydrationRuntime(dir, served).connections,
               alias,
            ),
         ).toEqual(expected);
      } finally {
         await destination.close();
         await packageDuckDB.close();
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });
});
