// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Where a compile finds a table in a contract: by the name that it asks for, at the
// place where that was read, wherever the connection's settings lead the name now.
import { describe, expect, it } from "bun:test";
import { placesOf } from "../compile/saves/whole_saves";
import { managedSchemas } from "../connections/connection_type";
import { AskedNames } from "./asked_names";
import type { VersionContract } from "./contract";
import { type ConnectionReads, ContractSchemas } from "./contract_schemas";

/** A contract that holds a table at each `held`, as read for `asked`. */
const holding = (
   dialect: string,
   ...tables: [asked: string, held: string][]
): VersionContract => ({
   formatVersion: 1,
   capturedAt: "2026-12-31T00:00:00.000Z",
   inputs: tables.map(([asked, held]) => ({
      connectionName: "wh",
      kind: "table",
      origin: "connection",
      handle: held,
      schema: {
         type: "table",
         name: `wh:${asked}`,
         tablePath: held,
         connection: "wh",
         dialect,
         fields: [{ name: "id", type: "string" }],
      },
   })) as unknown as VersionContract["inputs"],
});

type Settings = Omit<ConnectionReads, "name" | "extractAddresses">;

/** What a compile on `settings` is answered for `asked`: a path, or why not. */
function answered(
   contract: VersionContract,
   settings: Settings,
   asked: string,
   readAt?: ConstructorParameters<typeof ContractSchemas>[1],
   name = "wh",
): string | undefined {
   const schemas = new ContractSchemas(contract, readAt);
   const on = { name, extractAddresses: new Map(), ...settings };
   const at = schemas.heldTable(on, asked);
   if (at && "refused" in at) return at.refused;
   if (!at) return undefined;
   const { dialect } = contract.inputs[0]!.schema as { dialect: string };
   const answer = schemas.answerTable(name, dialect, asked, at.handle)!;
   return "refused" in answer ? answer.refused : answer.schema.tablePath;
}

const BIGQUERY = { connectionType: "bigquery" };
const UNSAID = "`{{projectId}}`.d.t";

describe("the table that a contract holds for a name", () => {
   const cases: [
      string,
      string,
      Settings,
      held: string[],
      found: string | undefined,
   ][] = [
      [
         "where the settings lead there",
         "standardsql",
         { ...BIGQUERY, bigQueryProject: "p" },
         ["p.d.t"],
         "p.d.t",
      ],
      [
         "where they lead to another project",
         "standardsql",
         { ...BIGQUERY, bigQueryProject: "q" },
         ["p.d.t"],
         "p.d.t",
      ],
      [
         "the one that the settings lead to, of two",
         "standardsql",
         { ...BIGQUERY, bigQueryProject: "q" },
         ["p.d.t", "q.d.t"],
         "q.d.t",
      ],
      [
         "one of two that the settings do not lead to",
         "standardsql",
         { ...BIGQUERY, bigQueryProject: "r" },
         ["p.d.t", "q.d.t"],
         "p.d.t",
      ],
      [
         "under the credential's project, which none names",
         "standardsql",
         BIGQUERY,
         [UNSAID],
         UNSAID,
      ],
      [
         "the one under a project, where the settings name none",
         "standardsql",
         BIGQUERY,
         ["p.d.t"],
         "p.d.t",
      ],
      [
         "under another destination",
         "duckdb",
         {
            connectionType: "ducklake",
            movesTo: {
               connection: "wh",
               destination: "new",
               schemas: managedSchemas(["d"]),
            },
         },
         ["old.d.t"],
         "old.d.t",
      ],
      [
         "under the catalog of a DuckLake connection",
         "duckdb",
         { connectionType: "ducklake" },
         ["wh.d.t"],
         "wh.d.t",
      ],
      [
         // That its settings do not lead there is the check's to say.
         "at another table, on a connection whose settings move no name",
         "postgres",
         { connectionType: "postgres" },
         ["other.t"],
         "other.t",
      ],
      [
         "none that a remote server may read elsewhere by now",
         "duckdb",
         { connectionType: "publisher" },
         ["remote.d.t"],
         undefined,
      ],
      [
         "the address of an extract's copy for no other name",
         "duckdb",
         { connectionType: "ducklake" },
         ["lake.d.t__x0123456789abcdef"],
         undefined,
      ],
      [
         "none in a schema that the connection may not read",
         "duckdb",
         {
            connectionType: "ducklake",
            movesTo: {
               connection: "wh",
               destination: "new",
               schemas: managedSchemas(["other"]),
            },
         },
         ["old.d.t"],
         undefined,
      ],
   ];
   it.each(cases)("is %s", (_, dialect, settings, held, found) => {
      const contract = holding(
         dialect,
         ...held.map((at) => ["d.t", at] as [string, string]),
      );
      expect(answered(contract, settings, "d.t")).toBe(found as string);
   });

   it("is none of several where the settings name no project, and that is said", () => {
      const on = {
         name: "wh",
         extractAddresses: new Map<string, string>(),
         ...BIGQUERY,
      };
      const held = holding("standardsql", ["d.t", "p.d.t"], ["d.t", "q.d.t"]);
      expect(new ContractSchemas(held).heldTable(on, "d.t")).toEqual({
         refused: expect.stringContaining("under more than one project"),
      });
      // A version file says which one it was.
      expect(
         new ContractSchemas(held, [
            { connection: "wh", asked: "d.t", held: "q.d.t" },
         ]).heldTable(on, "d.t"),
      ).toEqual({ handle: "q.d.t" });
   });

   it("is on a package's own duckdb the name itself alone", () => {
      const contract = holding("duckdb", ["orders.csv", "salaries.csv"]);
      for (const input of contract.inputs) {
         input.connectionName = "duckdb";
         Object.assign(input.schema as object, {
            connection: "duckdb",
            name: "duckdb:orders.csv",
         });
      }
      const ask = (asked: string) =>
         answered(contract, {}, asked, undefined, "duckdb");
      expect(ask("orders.csv")).toBeUndefined();
      expect(ask("salaries.csv")).toBe("salaries.csv");
   });
});

describe("a name that a contract holds no table for, but tables in full", () => {
   const inFull = (publisher: string | undefined, ...held: string[]) => ({
      ...holding(
         "standardsql",
         ...held.map((at) => [at, at] as [string, string]),
      ),
      ...(publisher !== undefined && { capturedBy: { publisher } }),
   });
   const at = (
      bigQueryProject: string | undefined,
      contract: VersionContract,
   ) => answered(contract, { ...BIGQUERY, bigQueryProject }, "d.t");

   it.each([undefined, "0.26.0", "0.30.5"])(
      "may have been read at one in another project, by a contract of %s",
      (publisher) => {
         // It is refused there: nothing says which of the two it was.
         expect(at("q", inFull(publisher, "p.d.t"))).toBe("p.d.t");
         expect(at("q", inFull(publisher, "`p`.d.`t`"))).toBe("`p`.d.`t`");
         expect(at("q", inFull(publisher, "p.d.t", "q.d.t"))).toBe("p.d.t");
         // So too where the project did not change: the contract says the same then.
         expect(at("p", inFull(publisher, "p.d.t", "q.d.t"))).toBe("q.d.t");
         expect(at(undefined, inFull(publisher, "p.d.t"))).toBe("p.d.t");
         // Under the project of now, and another table: the capture reads it.
         expect(at("p", inFull(publisher, "p.d.t"))).toBeUndefined();
         expect(
            at("q", inFull(publisher, "p.d.u", "p.x.t", "d.t.u")),
         ).toBeUndefined();
      },
   );

   it.each(["0.31.0", "0.33.0", "1.0.0", "0.0.0"])(
      "was not read there by a contract of %s, which would say so",
      (publisher) => {
         expect(at("q", inFull(publisher, "p.d.t"))).toBeUndefined();
      },
   );

   it("is no other table where the contract says which it was", () => {
      const contract = {
         ...holding("standardsql", ["d.t", "p.d.t"], ["q.d.t", "q.d.t"]),
         capturedBy: { publisher: "0.30.0" },
      };
      expect(at("p", contract)).toBe("p.d.t");
      expect(at("q", contract)).toBe("p.d.t");
      expect(at("r", contract)).toBe("p.d.t");
   });
});

describe("a table that the lookup finds where the settings do not lead", () => {
   const places = [
      "other.t",
      "old.d.t",
      '"other schema".t',
      '"extract target".t',
      '"extract target".other',
      "'/data/extract target/t.csv'",
      "old.d.t__x0123456789abcdef",
      "old.d.t__x0123456789abcdef__g1",
   ];
   const settings: Settings[] = [
      { connectionType: "duckdb" },
      { connectionType: "postgres" },
      { connectionType: "ducklake" },
      {
         connectionType: "ducklake",
         movesTo: {
            connection: "wh",
            destination: "new",
            schemas: managedSchemas(["d"]),
         },
      },
   ];
   it.each(["t", "d.t"])("is refused before it is read, for %s", (asked) => {
      const found = new Set<string>();
      for (const on of settings) {
         for (const held of places) {
            const contract = holding("duckdb", [asked, held]);
            const at = new ContractSchemas(contract).heldTable(
               { name: "wh", extractAddresses: new Map(), ...on },
               asked,
            );
            if (!at || "refused" in at) continue;
            const { handle } = at;
            found.add(handle);
            const names = new AskedNames(
               { readAt: placesOf([], contract), dialects: [] },
               () => ({ name: "wh", dialect: "duckdb", ...on }),
            );
            expect(names.table("wh", handle, () => false)).toMatchObject({
               kind: "resolves_elsewhere",
               asked,
               held,
            });
         }
      }
      // An address is found for no other name, nor the name that a save gives a target.
      expect([...found]).toEqual(
         places.filter(
            (held) =>
               !held.endsWith("__x0123456789abcdef") &&
               !(asked === "t" && held === '"extract target".t'),
         ),
      );
   });
});

describe("a name that was read at a recorded place", () => {
   const contract = holding("standardsql", ["d.t", "p.d.t"], ["d.t", "q.d.t"]);
   const at = (held: string) => [{ connection: "wh", asked: "d.t", held }];

   it("is found there, wherever the settings lead", () => {
      for (const bigQueryProject of ["p", "q", "r"]) {
         for (const held of ["p.d.t", "q.d.t"]) {
            expect(
               answered(
                  contract,
                  { ...BIGQUERY, bigQueryProject },
                  "d.t",
                  at(held),
               ),
            ).toBe(held);
         }
      }
   });

   it("is found as without the record, where the contract holds nothing there", () => {
      const settings = { ...BIGQUERY, bigQueryProject: "q" };
      expect(answered(contract, settings, "d.t", at("gone.d.t"))).toBe("q.d.t");
   });
});

it("refuses a held name that is no table name, and takes each that is", () => {
   const LAKE = { connectionType: "ducklake" };
   for (const held of [
      "(select 1)",
      "d.t; drop",
      "d.t -- x",
      "d.t /* x */",
      // DuckDB reads such a name as a file.
      "my-lake.d.t",
   ]) {
      expect(answered(holding("duckdb", ["d.t", held]), LAKE, "d.t")).toContain(
         "its table path is not canonical",
      );
   }
   for (const held of ["lake.d.t", '"my-lake".d.t']) {
      expect(answered(holding("duckdb", ["d.t", held]), LAKE, "d.t")).toBe(
         held,
      );
   }
});
