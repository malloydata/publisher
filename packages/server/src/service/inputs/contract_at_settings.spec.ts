// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { upstreamTableKey } from "../materialization/domain/upstream_schemas";
import { inputKey } from "../model/ir/column_reads";
import type { InputContract, VersionContract } from "./contract";
import {
   connectionsLeft,
   contractAtSettings,
   placeOf,
   shortNamesOf,
   withoutLeft,
} from "./contract_at_settings";

const ID = { name: "id", type: "number", numberKind: "integer" } as const;
const TEXT = { name: "id", type: "string" } as const;

const table = (
   handle: string,
   asked: string[],
   {
      columns = [{ ...ID, nativeType: "INT64" }],
      fields = [ID] as readonly object[],
   }: { columns?: InputContract["columns"]; fields?: readonly object[] } = {},
): InputContract => ({
   connectionName: "bq",
   handle,
   kind: "table",
   origin: "inferred",
   columns,
   schema: {
      type: "table",
      name: `bq:${asked[0] ?? handle}`,
      tablePath: handle,
      connection: "bq",
      dialect: "standardsql",
      fields,
   },
   ...(asked.length > 1 && { alsoAskedAs: asked.slice(1) }),
});
const contract = (
   inputs: InputContract[],
   more: Partial<VersionContract> = {},
): VersionContract => ({
   formatVersion: 1,
   capturedAt: "2027-01-01T00:00:00.000Z",
   capturedBy: { publisher: "0.33.0" },
   inputs,
   ...more,
});
const inProject = (bigQueryProject?: string, connectionType = "bigquery") => ({
   name: "bq",
   connectionType,
   ...(bigQueryProject !== undefined && { bigQueryProject }),
});
const at = (stored: VersionContract, project?: string) =>
   contractAtSettings(stored, () => inProject(project));
const handles = (of: VersionContract | undefined) =>
   of?.inputs.map(({ handle, schema }) => [
      handle,
      (schema as { name: string }).name,
   ]);

describe("a contract where the connections lead its names now", () => {
   it("holds a name in the project of now, with the columns that it was published with", () => {
      const stored = contract([table("p.d.t", ["d.t"])], {
         upstreamSchemas: {
            [upstreamTableKey({ connectionName: "bq", table: "p.d.t" })]: {
               columns: [{ name: "id", nativeType: "INT64" }],
            },
         },
      });
      const before = JSON.stringify(stored);
      const now = at(stored, "q")!;
      expect(now.moved).toEqual([
         { connection: "bq", asked: "d.t", from: "p.d.t", to: "q.d.t" },
      ]);
      expect(withoutLeft(now.contract, now.left).inputs).toEqual([
         table("q.d.t", ["d.t"]),
      ]);
      expect(
         now.contract.upstreamSchemas?.[
            upstreamTableKey({ connectionName: "bq", table: "q.d.t" })
         ],
      ).toEqual({ columns: [{ name: "id", nativeType: "INT64" }] });
      expect(JSON.stringify(stored)).toBe(before);
   });

   it("is the one in the store where nothing moves", () => {
      expect(at(contract([table("p.d.t", ["d.t"])]), "p")).toBeUndefined();
      expect(at(contract([table("p.d.t", [])]), "q")).toBeUndefined();
   });

   it("leaves the name in full where it is, as far as the version reads it", () => {
      const now = at(contract([table("p.d.t", ["d.t"])]), "q")!;
      expect(handles(now.contract)).toEqual([
         ["p.d.t", "bq:p.d.t"],
         ["q.d.t", "bq:d.t"],
      ]);
      const read = [
         { connection: "bq", asked: "p.d.t", held: "p.d.t" },
         { connection: "bq", asked: "d.t", held: "q.d.t" },
      ];
      expect(withoutLeft(now.contract, now.left, read)).toEqual(now.contract);
   });

   it("has one entry for a table that the contract holds already", () => {
      const other = { ...ID, name: "other", nativeType: "INT64" };
      const fields = [ID, { ...ID, name: "other" }];
      const now = at(
         contract([
            table("p.d.t", ["d.t"], { fields }),
            table("q.d.t", [], { fields, columns: [other] }),
         ]),
         "q",
      )!;
      expect(withoutLeft(now.contract, now.left).inputs).toEqual([
         table("q.d.t", ["d.t"], {
            fields,
            columns: [other, { ...ID, nativeType: "INT64" }],
         }),
      ]);
   });

   it("does not follow a name to a table that the contract holds with other columns", () => {
      const p = table("p.d.t", ["d.t"]);
      for (const other of [
         table("q.d.t", [], { fields: [TEXT] }),
         table("q.d.t", [], { fields: [] }),
         table("q.d.t", [], { columns: [{ ...ID, nativeType: "STRING" }] }),
      ]) {
         const stored = contract([p, other]);
         expect(at(stored, "q")).toBeUndefined();
         expect(at(stored, "r")?.moved).toHaveLength(1);
         const [name] = shortNamesOf(stored);
         expect(placeOf(name!, inProject("q"), "follow", "p.d.t")).toBe(
            "p.d.t",
         );
      }
   });

   it("follows nothing where the contract or the settings do not say enough", () => {
      const p = table("p.d.t", ["d.t"]);
      const old = contract([p], { capturedBy: { publisher: "0.30.2" } });
      expect(at(old, "q")).toBeUndefined();
      expect(at(contract([p]), undefined)).toBeUndefined();
      expect(
         at(contract([table("`{{projectId}}`.d.t", ["d.t"])]), "q"),
      ).toBeUndefined();
      expect(
         contractAtSettings(contract([p]), () => inProject("q", "snowflake")),
      ).toBeUndefined();
      expect(contractAtSettings(contract([p]), () => undefined)).toBe(
         undefined,
      );
   });

   it("does not follow a name whose table an SQL text names in full", () => {
      const text: InputContract = {
         ...table("sql", []),
         kind: "sql",
         selectStr: "SELECT * FROM (SELECT base.id FROM `p`.d.t as base) x",
      };
      expect(at(contract([table("p.d.t", ["d.t"]), text]), "q")).toBe(
         undefined,
      );
   });

   it("says of a name under two projects only the one of now", () => {
      const stored = contract([
         table("p.d.t", ["d.t"]),
         table("q.d.t", ["d.t"]),
      ]);
      const now = at(stored, "q")!;
      expect(now.moved).toEqual([]);
      expect([...now.left]).toEqual([inputKey("bq", "p.d.t")]);
      expect(handles(withoutLeft(now.contract, now.left))).toEqual([
         ["q.d.t", "bq:d.t"],
      ]);
      // Neither: nothing says which of them it would follow.
      expect(at(stored, "r")).toBeUndefined();
   });

   it("moves each of two names of one table", () => {
      const now = at(contract([table("p.d.t", ["d.t", "`d`.t"])]), "q")!;
      expect(handles(withoutLeft(now.contract, now.left))).toEqual([
         ["q.`d`.t", "bq:`d`.t"],
         ["q.d.t", "bq:d.t"],
      ]);
   });
});

describe("the connections that lead a contract's name elsewhere", () => {
   it("has one where no table of a name is where that leads now", () => {
      const left = (places: string[], asked: string[], project?: string) => [
         ...connectionsLeft(
            contract(places.map((place) => table(place, asked))),
            () => inProject(project),
         ),
      ];
      expect(left(["p.d.t"], ["d.t"], "q")).toEqual(["bq"]);
      expect(left(["p.d.t"], ["d.t"], "p")).toEqual([]);
      expect(left(["p.d.t", "q.d.t"], ["d.t"], "q")).toEqual([]);
      // Named in full, and where the settings cannot say it.
      expect(left(["p.d.t"], ["p.d.t"], "q")).toEqual([]);
      expect(left(["`{{projectId}}`.d.t"], ["d.t"], "q")).toEqual([]);
   });
});

describe("where a name is read now", () => {
   const [name] = shortNamesOf(contract([table("p.d.t", ["d.t"])]));

   it("is where the contract has it, unless the environment follows", () => {
      const place = (
         project: string,
         moves: "refuse" | "follow",
         held: string,
      ) => placeOf(name!, inProject(project), moves, held);
      expect(place("q", "refuse", "p.d.t")).toBe("p.d.t");
      expect(place("q", "follow", "p.d.t")).toBe("q.d.t");
      expect(place("r", "follow", "q.d.t")).toBe("r.d.t");
      // Compiled while the environment followed, which it does no more.
      expect(place("q", "refuse", "q.d.t")).toBe("p.d.t");
   });
});
