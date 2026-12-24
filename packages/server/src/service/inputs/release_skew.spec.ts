// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The cross-release gate (docs/inputs.md, "A contract captured by another
// release"): contracts from earlier releases, held to this release's reading
// of the same data. Any input that would refuse fails the gate, so a later
// Malloy, driver or catalog-reader change that reads an unchanged table
// differently is caught here rather than on every upgraded worker. The
// v0.25.0 contracts pass on 0.25.0's own code too: they are a forward
// regression gate, not a test of this fix; the hand-written spellings are.
//
// testdata/release_skew holds:
// - duckdb/: a package and the SQL of its data, with the contract v0.25.0
//   captured from it (contract.v0.25.0.json, by a real v0.25.0 load);
// - catalog.json: a hand-written table per dialect, its columns as that
//   catalog spells them, and contracts.v0.25.0.json, MODELLED rather than
//   captured: v0.25.0's buildContract over v0.25.0's Malloy type mapping of
//   that catalog, with no warehouse behind it;
// - earlier_spellings.json: hand-written columns as one reader spelled them
//   against another reader's spelling of the same type.
//
// A new release whose capture differs adds its own contract files here; old
// ones stay, as every release must read them.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { MalloyConfig, getDialect } from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { Package } from "../package/package";
import {
   usePackageLoadPool,
   writeTempPackage,
} from "../../test_helpers/temp_package";
import {
   checkInferred,
   setInputCheckModeForTests,
   type FindingDraft,
} from "./binding_check";
import {
   decodeContract,
   type InputContract,
   type VersionContract,
} from "./contract";
import { currentRelease } from "./release";

usePackageLoadPool();

const FIXTURES = path.join(__dirname, "testdata", "release_skew");
const json = (file: string): unknown =>
   JSON.parse(fs.readFileSync(path.join(FIXTURES, file), "utf8"));

/** The error findings, each as `code: columns`, for a failure that says which. */
const refusals = (findings: readonly FindingDraft[]): string[] =>
   findings
      .filter((f) => f.severity === "error")
      .map(
         (f) =>
            `${f.detail?.virtualName}: ${f.code} ${JSON.stringify(f.detail?.tableColumns ?? [])}`,
      );

describe("contracts from v0.25.0, checked by this release", () => {
   const loaded: Package[] = [];
   const temp = writeTempPackage(
      {
         "model.malloy": fs.readFileSync(
            path.join(FIXTURES, "duckdb", "model.malloy"),
            "utf8",
         ),
      },
      { name: "skew" },
   );
   afterAll(async () => {
      setInputCheckModeForTests(undefined);
      for (const p of loaded) await p.releaseConnections();
      temp.cleanup();
   });

   it("refuses no DuckDB input over the data it was captured from", async () => {
      const data = path.join(temp.dir, "data");
      fs.mkdirSync(data, { recursive: true });
      const writer = new DuckDBConnection("writer", ":memory:");
      try {
         for (const [table, select] of Object.entries(
            json("duckdb/data.json") as Record<string, string>,
         )) {
            await writer.runSQL(
               `COPY (${select}) TO '${path.join(data, `${table}.parquet`).replace(/'/g, "''")}' (FORMAT PARQUET)`,
            );
         }
      } finally {
         await writer.close();
      }
      setInputCheckModeForTests("enforce");
      const contract = decodeContract(json("duckdb/contract.v0.25.0.json"));
      expect(contract.capturedBy).toBeUndefined();
      const pkg = await Package.create(
         "env",
         "skew",
         temp.dir,
         new MalloyConfig({ connections: {} }),
         false,
         { versionId: "1.0.0", inputs: { contract } },
      );
      loaded.push(pkg);
      expect(refusals(pkg.getInputFindings())).toEqual([]);
      // Every check finished: one that ran out of time reports only that,
      // and would pass the rest of this gate without comparing anything.
      expect(
         pkg
            .getInputFindings()
            .filter((f) => f.code === "load-check-incomplete"),
      ).toEqual([]);
      // Every input of the old contract was checked and bound, none left out.
      const checked = pkg.inputsAnswer().inputs ?? [];
      expect(checked.map((r) => r.handle).sort()).toEqual(
         contract.inputs.map((i) => i.handle).sort(),
      );
      expect(checked.map((r) => r.verdict)).toEqual(checked.map(() => "bound"));
   });

   it("records this release in a contract it captures over the same data", async () => {
      const pkg = await Package.create(
         "env",
         "skew",
         temp.dir,
         new MalloyConfig({ connections: {} }),
         false,
         { versionId: "1.0.1" },
      );
      loaded.push(pkg);
      expect(pkg.getInputContract()?.capturedBy).toEqual(currentRelease());
   });

   const catalog = json("catalog.json") as Record<
      string,
      {
         connection: string;
         table: string;
         columns: { name: string; nativeType: string }[];
      }
   >;
   const contracts = json("contracts.v0.25.0.json") as Record<string, unknown>;

   it("has a modelled contract for each dialect in the catalog", () => {
      expect(Object.keys(contracts).sort()).toEqual(
         Object.keys(catalog).sort(),
      );
   });

   for (const [dialect, table] of Object.entries(catalog)) {
      it(`refuses no ${dialect} input as this release's type mapping reads it`, () => {
         const contract = decodeContract(contracts[dialect]);
         const mapping = getDialect(dialect);
         const live = {
            schema: {
               type: "table",
               name: table.table,
               dialect,
               tablePath: table.table,
               connection: table.connection,
               fields: table.columns.map((c) => ({
                  name: c.name,
                  ...mapping.sqlTypeToMalloyType(c.nativeType),
               })),
            },
            nativeTypes: new Map(
               table.columns.map((c) => [c.name, c.nativeType]),
            ),
         };
         for (const input of contract.inputs) {
            expect(refusals(checkInferred(input, live, ["orders"]))).toEqual(
               [],
            );
         }
      });
   }
});

describe("columns an earlier reader spelled another way", () => {
   const { cases } = json("earlier_spellings.json") as {
      cases: {
         dialect: string;
         column: string;
         captured: { type: string; numberKind?: string; nativeType: string };
         read: { type: string; numberKind?: string; nativeType: string };
      }[];
   };
   const field = (
      name: string,
      c: { type: string; numberKind?: string; nativeType: string },
   ) => ({
      name,
      type: c.type,
      ...(c.numberKind ? { numberType: c.numberKind } : {}),
   });

   for (const c of cases) {
      it(`refuses no ${c.dialect} ${c.captured.nativeType} read as ${c.read.nativeType}`, () => {
         const schema = (side: typeof c.captured) => ({
            type: "table",
            name: "t",
            dialect: c.dialect,
            tablePath: "t",
            connection: "conn",
            fields: [field(c.column, side)],
         });
         const input = {
            connectionName: "conn",
            handle: "t",
            kind: "table",
            origin: "inferred",
            columns: [{ name: c.column, ...c.captured }],
            schema: schema(c.captured),
         } as InputContract;
         const findings = checkInferred(
            input,
            {
               schema: schema(c.read),
               nativeTypes: new Map([[c.column, c.read.nativeType]]),
            },
            ["s"],
         );
         expect(refusals(findings)).toEqual([]);
         // Reported, unless the two read alike.
         expect(findings.map((f) => f.code)).toEqual(
            c.captured.nativeType === c.read.nativeType &&
               c.captured.type === c.read.type &&
               c.captured.numberKind === c.read.numberKind
               ? []
               : ["load-type-field-remapped"],
         );
      });
   }
});

describe("a version DuckDB 1.5.5 captured with expressions that have no alias", () => {
   // 1.5.5's name for each expression, by this DuckDB's.
   const OLD: Record<string, string> = {
      "\"trim\"(' a ')": "main.\"trim\"(' a ')",
      "CAST('2024-01-01' AS date)": "CAST('2024-01-01' AS \"DATE\")",
      "list_value(1, 2)": "main.list_value(1, 2)",
      "struct_pack(k := 1)": "main.struct_pack(k := 1)",
   };
   const SELECT =
      "select 1 as id, trim(' a '), cast('2024-01-01' as date), [1, 2], {'k': 1}";
   const quoted = `\`${OLD["\"trim\"(' a ')"]}\``;
   const model = (column: string) => `
source: free is duckdb.sql("""${SELECT}""") extend { measure: n is count() }
source: joined is duckdb.sql("select 1 as id") extend { join_one: free on id = free.id }
source: used is duckdb.sql("""${SELECT}, 2 as other""") extend { dimension: d is ${column} }
`;
   const loaded: Package[] = [];
   const temps: { cleanup: () => void }[] = [];

   afterAll(async () => {
      setInputCheckModeForTests(undefined);
      for (const p of loaded) await p.releaseConnections();
      for (const t of temps) t.cleanup();
   });

   async function load(
      text: string,
      versionId: string,
      contract?: VersionContract,
   ): Promise<Package> {
      const temp = writeTempPackage(
         { "model.malloy": text },
         { name: "names" },
      );
      temps.push(temp);
      const pkg = await Package.create(
         "env",
         "names",
         temp.dir,
         new MalloyConfig({ connections: {} }),
         false,
         { versionId, ...(contract ? { inputs: { contract } } : {}) },
      );
      loaded.push(pkg);
      return pkg;
   }

   it("refuses only a source whose old name the model uses", async () => {
      setInputCheckModeForTests("enforce");
      const now = await load(model("id"), "1.0.0");
      let text = JSON.stringify(now.getInputContract());
      for (const [name, old] of Object.entries(OLD)) {
         const from = `"name":${JSON.stringify(name)}`;
         // A DuckDB that names it otherwise needs its name here.
         expect(text).toContain(from);
         text = text.replaceAll(from, `"name":${JSON.stringify(old)}`);
      }
      const pkg = await load(
         model(quoted),
         "1.0.1",
         decodeContract(JSON.parse(text)),
      );
      const bySource = (severity: string) =>
         pkg
            .getInputFindings()
            .filter((f) => f.severity === severity)
            .map((f) => `${f.location?.sourceName} ${f.code}`)
            .sort();
      expect(bySource("error")).toEqual(["used load-type-field-missing"]);
      expect(bySource("warn")).toEqual([
         "free load-type-field-remapped",
         "joined load-type-field-remapped",
      ]);
   });
});
