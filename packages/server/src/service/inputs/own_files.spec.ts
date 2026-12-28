// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** The check of a version's own files, over a real DuckDB and real files. */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import type { Connection } from "@malloydata/malloy";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describeOutputTypes } from "../extracts/describe_extract";
import type { VersionInput } from "./checker";
import { type ContractColumn, decodeContract } from "./contract";
import { isFileToCheck, OwnFiles } from "./own_files";

const MINUTE = 60_000;
let dir: string;
let duckdb: DuckDBConnection;
let files: OwnFiles;
let opens: number;
let fails: boolean;
let aheadMs: number;

beforeEach(async () => {
   dir = await mkdtemp(join(tmpdir(), "own-files-"));
   duckdb = new DuckDBConnection("duckdb", ":memory:", dir);
   await writeFile(join(dir, "orders.csv"), "id,at\n1,late\n");
   await duckdb.runSQL(
      `COPY (SELECT 1::BIGINT AS id) TO '${join(dir, "orders.parquet")}'`,
   );
   opens = 0;
   fails = false;
   aheadMs = 0;
   files = new OwnFiles(
      {
         describe: describeOutputTypes,
         clock: {
            now: () => new Date(Date.now() + aheadMs),
            after: (ms, then) => {
               const timer = setTimeout(then, ms);
               return () => clearTimeout(timer);
            },
         },
      },
      { packageName: "p", versionId: "1.0.0" },
   );
});

afterEach(async () => {
   await duckdb.close();
   await rm(dir, { recursive: true, force: true });
});

const ID: ContractColumn = {
   name: "id",
   type: "number",
   numberKind: "bigint",
   nativeType: "BIGINT",
};
const TEXT: ContractColumn = {
   name: "at",
   type: "string",
   nativeType: "VARCHAR",
};

function file(
   asked: string,
   columns: ContractColumn[] = [ID],
   publisher = "0.29.0",
): VersionInput {
   return {
      name: { connectionName: "duckdb", kind: "table", asked },
      contract: {
         connectionName: "duckdb",
         handle: asked,
         kind: "table",
         origin: "inferred",
         columns,
         schema: { dialect: "duckdb" },
      },
      capturedBy: { publisher },
   };
}

async function ask(...inputs: VersionInput[]) {
   const states = await files.beforeQuery("e", inputs, async () => {
      opens += 1;
      if (fails) throw new Error("out of reach");
      return duckdb as unknown as Connection;
   });
   return states.map(({ verdict }) => verdict);
}

describe("OwnFiles", () => {
   it("checks a file once, however many queries wait for it", async () => {
      const input = file("orders.parquet");
      const answers = await Promise.all([ask(input), ask(input), ask(input)]);
      expect(answers.flat()).toEqual(
         Array(3).fill({ state: "bound", widened: [] }),
      );
      const once = opens;
      aheadMs = 24 * 60 * MINUTE;
      expect(await ask(input)).toMatchObject([{ state: "bound" }]);
      expect(opens).toBe(once);
   });

   it("breaks a file with a column that now has another type, and no other", async () => {
      await writeFile(
         join(dir, "orders.csv"),
         "id,at\n1,2024-01-01 10:00+02\n",
      );
      expect(
         await ask(file("orders.csv", [ID, TEXT]), file("orders.parquet")),
      ).toMatchObject([
         {
            state: "broken",
            finding: {
               kind: "columns",
               columns: [
                  {
                     name: "at",
                     expected: "VARCHAR",
                     found: "TIMESTAMP WITH TIME ZONE",
                  },
               ],
            },
         },
         { state: "bound" },
      ]);
   });

   it("leaves a file waiting that it cannot read, and tries again after a minute", async () => {
      const input = file("orders.csv");
      fails = true;
      expect(await ask(input)).toMatchObject([{ state: "waiting" }]);
      fails = false;
      const tried = opens;
      expect(await ask(input)).toMatchObject([{ state: "waiting" }]);
      expect(opens).toBe(tried);
      aheadMs = MINUTE + 1;
      expect(await ask(input)).toMatchObject([{ state: "bound" }]);
   });

   it("is for files that DuckDB 1.x described, on the package's own connection", () => {
      const old = file("orders.csv");
      expect(isFileToCheck(old)).toBe(true);
      expect(isFileToCheck({ ...old, capturedBy: undefined })).toBe(true);
      expect(isFileToCheck(file("orders.csv", [ID], "0.30.0"))).toBe(false);
      expect(
         isFileToCheck({ ...old, name: { ...old.name, connectionName: "wh" } }),
      ).toBe(false);
   });
});

it("answers over the files of a version of 0.29.6", async () => {
   const recorded = async (name: string) =>
      JSON.parse(
         await readFile(
            join(import.meta.dir, "testdata/release_skew/duckdb_names", name),
            "utf8",
         ),
      ) as Record<string, Record<string, unknown>>;
   const { parquet, json } = await recorded("data.json");
   const contract = decodeContract(await recorded("contract.v0.29.6.json"));
   await mkdir(join(dir, "data"));
   await writeFile(join(dir, "data/calls.json"), JSON.stringify(json.calls));
   await duckdb.runSQL(
      `COPY (${parquet.events}) TO '${join(dir, "data/events.parquet")}'`,
   );
   const inputs = contract.inputs.map(
      (input): VersionInput => ({
         name: {
            connectionName: input.connectionName,
            kind: input.kind === "sql" ? "sql" : "table",
            asked: input.selectStr ?? input.handle,
         },
         contract: input,
         capturedBy: contract.capturedBy,
      }),
   );
   const found = await ask(...inputs);
   const told = found.map((verdict, i) => [
      inputs[i].name.asked.trim().replace(/\s+/g, " ").slice(0, 45),
      verdict.state === "broken" && verdict.finding.kind === "columns"
         ? verdict.finding.columns
         : verdict.state,
   ]);
   const at = { name: "at", found: "TIMESTAMP WITH TIME ZONE" };
   expect(told).toEqual([
      ["'data/calls.json'", [{ ...at, expected: "TIMESTAMP" }]],
      ["'data/events.parquet'", "bound"],
      ["SELECT * FROM read_parquet('data/events.parqu", "bound"],
      ["SELECT NULL AS n, [] AS e, [NULL] AS l, {'a':", "bound"],
      [
         "SELECT * FROM read_json('data/calls.json')",
         [{ ...at, expected: "timestamp" }],
      ],
   ]);
});
