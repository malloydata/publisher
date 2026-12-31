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
// - duckdb_names/: the same from v0.29.6, over the types DuckDB 2.0 names
//   otherwise than 1.5.5: untyped nulls, Parquet nanoseconds, and a JSON
//   file's times with a zone;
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
import { afterAll, afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { packageFromFolder } from "../../test_helpers/package_from_folder";
import type { Package } from "../package/package";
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
   type ContractColumn,
   decodeContract,
   type InputContract,
} from "./contract";
import { judge, type Observation } from "./judge";
import { unrecordedAudit } from "../governance/access_record";
import { currentRelease } from "./release";
import { SourceRefusedError } from "../../errors";

usePackageLoadPool();

const FIXTURES = path.join(__dirname, "testdata", "release_skew");
const json = (file: string): unknown =>
   JSON.parse(fs.readFileSync(path.join(FIXTURES, file), "utf8"));

/** `text` with `from` replaced. Throws where nothing matches, so a rewrite never leaves the fixture as it was. */
function rewritten(text: string, from: string | RegExp, to: string): string {
   const out = text.replace(from, () => to);
   if (out === text) throw new Error(`nothing in the text matches ${from}`);
   return out;
}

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
      const pkg = await packageFromFolder({
         environmentName: "env",
         packageName: "skew",
         packagePath: temp.dir,
         connections: new MalloyConfig({ connections: {} }),
         versionId: "1.0.0",
         contract,
      });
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
      const pkg = await packageFromFolder({
         environmentName: "env",
         packageName: "skew",
         packagePath: temp.dir,
         connections: new MalloyConfig({ connections: {} }),
         versionId: "1.0.1",
      });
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

describe("a contract from v0.29.6 over types DuckDB 2.0 names otherwise", () => {
   const names = json("duckdb_names/data.json") as {
      parquet: Record<string, string>;
      json: Record<string, Record<string, unknown>[]>;
   };
   const contract = decodeContract(json("duckdb_names/contract.v0.29.6.json"));
   const model = fs.readFileSync(
      path.join(FIXTURES, "duckdb_names", "model.malloy"),
      "utf8",
   );
   /** The model with no `::Call`: it declares a timestamp, which the file's times no longer are. */
   const withoutCall = (text: string) =>
      rewritten(text, /^(?:type: Call|source: typed_calls).*\n/gm, "");
   const loaded: Package[] = [];
   const temps: { cleanup: () => void }[] = [];
   afterEach(async () => {
      setInputCheckModeForTests(undefined);
      for (const p of loaded.splice(0)) await p.releaseConnections();
      for (const t of temps.splice(0)) t.cleanup();
   });

   /** The fixture's files in a package of their own, with `parquet`'s SELECT and `calls`' rows. */
   async function load(
      options: {
         contract?: typeof contract;
         text?: string;
         /** Loaded as a restart loads it: its check has yet to run. */
         check?: "later";
         mode?: "observe";
         connections?: Record<string, { is: string; setupSQL: string }>;
      } = {},
      parquet = names.parquet.events,
      calls: Record<string, unknown>[] = names.json.calls,
   ): Promise<Package> {
      const temp = writeTempPackage(
         { "model.malloy": options.text ?? model },
         { name: "skew" },
      );
      temps.push(temp);
      const data = path.join(temp.dir, "data");
      fs.mkdirSync(data, { recursive: true });
      fs.writeFileSync(path.join(data, "calls.json"), JSON.stringify(calls));
      const writer = new DuckDBConnection("writer", ":memory:");
      try {
         await writer.runSQL(
            `COPY (${parquet}) TO '${path.join(data, "events.parquet").replace(/'/g, "''")}' (FORMAT PARQUET)`,
         );
      } finally {
         await writer.close();
      }
      setInputCheckModeForTests(options.mode ?? "enforce");
      const pkg = await packageFromFolder({
         environmentName: "env",
         packageName: "skew",
         packagePath: temp.dir,
         connections: new MalloyConfig({
            connections: options.connections ?? {},
         }),
         versionId: "1.0.0",
         ...(options.contract && { contract: options.contract }),
         ...(options.check && { isUnchecked: true as const }),
      });
      loaded.push(pkg);
      return pkg;
   }

   /** `calls` with no zone on its times, whose types both releases name alike. */
   const unzoned = names.json.calls.map((c) => ({
      ...c,
      at: String(c.at).replace("Z", ""),
   }));

   /** The rows of `source` that its filters keep, by `by`, or why there are none. */
   async function kept(
      pkg: Package,
      source: string,
      by: string,
      givens: Record<string, string> = { SHOWN: "yes" },
   ) {
      try {
         const { compactResult } = await pkg
            .getModel("model.malloy")!
            .runQuery(unrecordedAudit(), {
               query: `run: ${source} -> { group_by: k is ${by}; order_by: k }`,
               givens,
            });
         return (compactResult as { k: unknown }[]).map((row) => row.k);
      } catch (error) {
         return (error as Error).name;
      }
   }

   it("refuses only a JSON file's times with a zone over the same data", async () => {
      const pkg = await load({ contract });
      const found = pkg.getInputFindings();
      expect(
         new Set(refusals(found).map((r) => r.replace(/^.*?: /, ""))),
      ).toEqual(new Set([`load-type-field-mismatch ["at"]`]));
      expect(new Set(found.map((f) => f.location?.sourceName))).toEqual(
         new Set(["calls", "read_calls", "typed_calls"]),
      );
   });

   // As text such a time now ends in its zone, so `!=` a text with none is
   // true of every row.
   const filtered = `${rewritten(model, "##! experimental.virtual_source", "##! experimental { virtual_source givens }\ngiven: SHOWN :: string")}
source: where_text is calls extend { where: at::string != '2024-01-02 03:04:05' }
#(access_filter) shown = $SHOWN
source: rule_text is calls extend {
  dimension: shown is pick 'yes' when at::string != '2024-01-02 03:04:05' else 'no'
}
source: where_time is calls extend { where: at != @2024-01-02 03:04:05[UTC] }
`;
   it("refuses a filter and an access rule that compare such a time as text", async () => {
      const old = await load({ contract, text: filtered });
      for (const source of ["where_text", "rule_text"]) {
         expect(await kept(old, source, "at.hour")).toBe("SourceRefusedError");
      }
   });

   it("answers from no source over a file before the check that its first query starts, whatever reaches it", async () => {
      const text = `${filtered}
source: one_h is duckdb.sql("SELECT 3 AS h")
source: joined is one_h extend { join_one: calls on h = hour(calls.at) }
source: joined_twice is one_h extend { join_one: joined on h = joined.h }
source: from_query is where_text -> { group_by: hh is at.hour }
query: named is duckdb.table('data/calls.json') -> { group_by: k is at.hour }
`;
      /** What the first query of a version just loaded answers. */
      const first = async (
         ask: (pkg: Package) => Promise<unknown>,
         calls?: Record<string, unknown>[],
      ) => {
         const pkg = await load(
            { contract, text, check: "later" },
            undefined,
            calls,
         );
         expect(pkg.getInputFindings()).toEqual([]);
         return ask(pkg);
      };
      const named = (pkg: Package) =>
         pkg
            .getModel("model.malloy")!
            .runQuery(unrecordedAudit(), {
               queryName: "named",
               givens: { SHOWN: "yes" },
            })
            .then(
               ({ compactResult }) => compactResult,
               (error: Error) => error.name,
            );
      // The times have a zone now, which only the check finds.
      const reach: [source: string, by: string][] = [
         ["calls", "at.hour"],
         ["read_calls", "at.hour"],
         ["typed_calls", "at.hour"],
         ["where_text", "at.hour"],
         ["rule_text", "at.hour"],
         ["joined", "h"],
         ["joined_twice", "h"],
         ["from_query", "hh"],
      ];
      for (const [source, by] of reach) {
         const answer = await first((pkg) => kept(pkg, source, by));
         expect([source, answer]).toEqual([source, "SourceRefusedError"]);
      }
      expect(await first(named)).toBe("SourceRefusedError");
      // What reads no such time answers, over the same data.
      for (const [source, by, rows] of [
         ["events", "id", expect.any(Array)],
         ["read_events", "id", expect.any(Array)],
         ["one_h", "h", [3]],
         ["nulls", "p.b", [1]],
      ] as const) {
         expect(await first((pkg) => kept(pkg, source, by))).toEqual(rows);
      }
      // And all of them where the times are as they were.
      for (const [source, by] of reach) {
         const answer = await first((pkg) => kept(pkg, source, by), unzoned);
         expect([source, answer]).toEqual([source, expect.any(Array)]);
      }
      expect(await first(named, unzoned)).toHaveLength(2);
   });

   it("loads and answers a version published with a signed link in its SQL", async () => {
      const text = `source: linked is made.sql("SELECT 1 AS id, 'https://h.example/a?X-Amz-Signature=0123' AS link")
`;
      const connections = { made: { is: "duckdb", setupSQL: "SELECT 1" } };
      const published = (await load({ text, connections })).getInputContract();
      const contract = {
         ...decodeContract(JSON.parse(JSON.stringify(published))),
      };
      const pkg = await load({ contract, text, connections });
      expect(pkg.getInputContract()?.inputs).toEqual(contract.inputs);
      expect(await kept(pkg, "linked", "id", {})).toEqual([1]);
   });

   it("answers from nothing over a view a connection's setupSQL makes of a file until its first check ends", async () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "setup-view-"));
      temps.push({
         cleanup: () => fs.rmSync(dir, { recursive: true, force: true }),
      });
      const data = path.join(dir, "calls.json");
      fs.writeFileSync(data, '{"id":1,"seen":"2024-01-02T03:04:05Z"}\n');
      const text = `##! experimental.givens
given: SHOWN :: string
source: viewed is made.table('v')
source: selected is made.sql("SELECT id, seen FROM v")
source: listed is made.sql("SELECT 1 AS id")
`;
      const connections = {
         made: {
            is: "duckdb",
            setupSQL: `CREATE OR REPLACE VIEW v AS SELECT * FROM read_json('${data}')`,
         },
      };
      const own = (await load({ text, connections })).getInputContract()!;
      const old = JSON.parse(
         JSON.stringify(own)
            .replaceAll('"timestamptz"', '"timestamp"')
            .replaceAll("TIMESTAMP WITH TIME ZONE", "TIMESTAMP"),
      );
      const pkg = await load({
         contract: { ...old, capturedBy: { publisher: "0.29.6" } },
         text,
         connections,
         check: "later",
      });
      expect(await kept(pkg, "viewed", "id")).toBe("SourceRefusedError");
      expect(await kept(pkg, "selected", "id")).toBe("SourceRefusedError");
      expect(await kept(pkg, "listed", "id")).toEqual([1]);
   });

   it("holds a view of a Parquet file's nanosecond times, and stops a build for the release's change as for any other", async () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "setup-view-"));
      temps.push({
         cleanup: () => fs.rmSync(dir, { recursive: true, force: true }),
      });
      const data = path.join(dir, "times.parquet");
      const text = `##! experimental.givens
given: SHOWN :: string
source: timed is made.table('timed')
source: drifted is made.table('drifted')
source: plain is made.table('plain')
`;
      const connections = {
         made: {
            is: "duckdb",
            setupSQL: `COPY (SELECT 1 AS id, '01:02:03.123456789'::TIME_NS AS t) TO '${data}' (FORMAT PARQUET);
CREATE OR REPLACE VIEW timed AS SELECT * FROM '${data}';
CREATE OR REPLACE TABLE drifted AS SELECT 1 AS id, DATE '2024-01-01' AS d;
CREATE OR REPLACE TABLE plain AS SELECT 1 AS id`,
         },
      };
      const old = structuredClone(
         (await load({ text, connections })).getInputContract()!,
      );
      // As 0.29.6 captured them.
      const as = (handle: string, name: string) => {
         const at = old.inputs.find((i) => i.handle.includes(handle))!;
         Object.assign(at.columns.find((c) => c.name === name)!, {
            type: "string",
            nativeType: name === "t" ? "TIME" : "VARCHAR",
         });
         const { fields } = at.schema as unknown as {
            fields: { name: string }[];
         };
         fields[fields.findIndex((f) => f.name === name)] = {
            name,
            type: "string",
         } as never;
      };
      as("timed", "t");
      as("drifted", "d");
      const pkg = await load({
         contract: { ...old, capturedBy: { publisher: "0.29.6" } },
         text,
         connections,
         check: "later",
      });
      const contents = pkg.getModel("model.malloy")!.getModelDef()!.contents;
      const refusal = async (name: string) =>
         (await pkg.buildRefusal(name, contents[name], { contents })) as
            | SourceRefusedError
            | undefined;
      const build = async (name: string) => (await refusal(name))?.finding.code;
      expect(await kept(pkg, "timed", "id")).toBe("SourceRefusedError");
      expect(await kept(pkg, "drifted", "id")).toBe("SourceRefusedError");
      expect(await kept(pkg, "plain", "id")).toEqual([1]);
      expect(
         await Promise.all(["timed", "drifted", "plain"].map(build)),
      ).toEqual([
         "load-type-field-mismatch",
         "load-type-field-mismatch",
         undefined,
      ]);
      // A build's own report can name the input.
      expect((await refusal("timed"))?.input?.handle).toBeTruthy();
   });

   it("still refuses such a time once its check ends", async () => {
      const pkg = await load({ contract, text: filtered, check: "later" });
      await pkg.checkInputs();
      expect(await kept(pkg, "where_text", "at.hour")).toBe(
         "SourceRefusedError",
      );
      expect(await kept(pkg, "events", "id")).toEqual(expect.any(Array));
   });

   it("holds nothing of a contract this release captured, nor with refuseOnDrift off", async () => {
      const text = withoutCall(filtered);
      const own = (await load({ text })).getInputContract()!;
      const again = await load({ contract: own, text, check: "later" });
      expect(again.refusedInputCount()).toBe(0);
      expect(await kept(again, "calls", "at.hour")).toEqual(expect.any(Array));
      const observed = await load({
         contract,
         check: "later",
         mode: "observe",
      });
      expect(observed.refusedInputCount()).toBe(0);
   });

   it("lets every row through them once published again, and the guide's filter does not", async () => {
      const again = await load({ text: withoutCall(filtered) });
      expect(await kept(again, "where_text", "at.hour")).toHaveLength(2);
      expect(await kept(again, "rule_text", "at.hour")).toHaveLength(2);
      expect(await kept(again, "where_time", "at.hour")).toHaveLength(1);
   });

   it("keeps the rows v0.29.6 kept where a filter reads a value that is null", async () => {
      const filters: [source: string, where: string, rows: number][] = [
         ["events", "none is null", 1],
         ["events", "none is not null", 0],
         ["events", "none != 5", 1],
         ["events", "none > 1 or none < 1", 0],
         ["events", "part.a != 1 and part.b = 1", 1],
         ["events", "nones.each != 3", 1],
         ["calls", "none is null", 2],
         ["calls", "none is not null", 0],
         ["calls", "none::string != 'x'", 2],
         ["calls", "part.b.c is not null", 0],
         ["calls", "rows.n is not null", 0],
         ["nulls", "n is null", 1],
         ["nulls", "n != 5", 1],
         ["nulls", "n > 1 or n < 1", 0],
         ["nulls", "p.a is null and p.b = 1", 1],
         ["nulls", "s.a is not null", 0],
      ];
      const text = `${filtered}
#(access_filter) shown = $SHOWN
source: rule_none is calls extend { dimension: shown is pick 'yes' when none is null else 'no' }
${filters.map(([source, where], i) => `source: f${i} is ${source} extend { where: ${where} }`).join("\n")}
`;
      const pkg = await load({ contract, text }, undefined, unzoned);
      const count = async (source: string) => {
         const { compactResult } = await pkg
            .getModel("model.malloy")!
            .runQuery(unrecordedAudit(), {
               query: `run: ${source} -> { aggregate: k is count() }`,
               givens: { SHOWN: "yes" },
            });
         return Number((compactResult as { k: unknown }[])[0].k);
      };
      const got: typeof filters = [];
      for (const [i, [source, where]] of filters.entries()) {
         got.push([source, where, await count(`f${i}`)]);
      }
      expect(got).toEqual(filters);
      expect(await count("rule_none")).toBe(2);
   });

   it("refuses nothing, and warns of nothing, over the same types", async () => {
      const pkg = await load({ contract }, undefined, unzoned);
      expect(pkg.getInputFindings()).toEqual([]);
      const checked = pkg.inputsAnswer().inputs ?? [];
      expect(checked).toHaveLength(contract.inputs.length);
      expect(checked.map((r) => r.verdict)).toEqual(checked.map(() => "bound"));
   });

   it("still refuses each column whose type did change", async () => {
      const text = await load(
         { contract },
         [
            [/'[^']*'::TIMESTAMPTZ_NS AS at,/, "'x' AS at,"],
            ["'03:04:05'::TIME_NS AS clock", "5 AS clock"],
            // All null at publish, and text now.
            ["NULL AS none", "'x' AS none"],
         ].reduce(
            (sql, [from, to]) => rewritten(sql, from, String(to)),
            names.parquet.events,
         ),
         names.json.calls.map((c) => ({ ...c, at: "soon", none: 7 })),
      );
      expect(
         refusals(text.getInputFindings()).filter((r) => r.startsWith("'")),
      ).toEqual(
         expect.arrayContaining([
            `'data/events.parquet': load-type-field-mismatch ["at","clock","none"]`,
            `'data/calls.json': load-type-field-mismatch ["at","none"]`,
         ]),
      );
   });

   it("refuses a value that was null in every row, inside a record, once it holds a number", async () => {
      const pkg = await load(
         { contract },
         undefined,
         unzoned.map((c) => ({ ...c, part: { a: 1, b: { c: 2 } } })),
      );
      expect(refusals(pkg.getInputFindings())).toEqual(
         expect.arrayContaining([
            `'data/calls.json': load-type-field-mismatch ["part"]`,
         ]),
      );
   });

   it("captures the same columns as v0.29.6, and holds its own contract", async () => {
      const untyped =
         withoutCall(model) +
         "source: computed is nulls extend { dimension: x is n + s.a + p.b }\n";
      const captured = (await load({ text: untyped })).getInputContract()!;
      const columns = (c: { inputs: InputContract[] }) =>
         c.inputs.flatMap((i) =>
            i.columns
               // A JSON file's zoned time is the one new type.
               .filter((column) => !(isCalls(i) && column.name === "at"))
               .map((column) => {
                  // An SQL text's columns have the database's own types from 0.31.0.
                  const { nativeType: _, ...malloys } = column;
                  return [
                     i.selectStr ?? i.handle,
                     i.selectStr ? malloys : column,
                  ];
               }),
         );
      const isCalls = (i: InputContract) =>
         (i.selectStr ?? i.handle).includes("calls.json");
      expect(columns(captured)).toEqual(columns(contract));
      for (const input of captured.inputs) {
         for (const column of input.columns) {
            expect([column.name, column.nativeType]).toEqual([
               column.name,
               expect.any(String),
            ]);
         }
      }
      const again = await load({ text: untyped, contract: captured });
      expect(again.getInputFindings()).toEqual([]);
   });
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
         expect(
            judged(
               input,
               c.dialect,
               [{ name: c.column, nativeType: c.read.nativeType }],
               [malloysOf(c.column, c.read as ContractColumn)],
            ),
         ).toMatchObject({ state: "bound", widened: [] });
      });
   }
});

/** The column `name` as Malloy reads it. */
const malloysOf = (
   name: string,
   { type, numberKind }: Pick<ContractColumn, "type" | "numberKind">,
) => ({ name, type, ...(numberKind ? { numberKind } : {}) });

/** What the judge says of `input` when a check now finds `columns`, which Malloy reads as `malloy`. */
const judged = (
   input: InputContract,
   dialect: string,
   columns: { name: string; nativeType: string }[],
   malloy: Observation["malloy"],
) =>
   judge(
      input,
      {
         connectionIdentity: "a",
         readerVersion: 1,
         checkedAt: new Date(0),
         catalog: columns,
         malloy,
      },
      { identity: "a", dialect, readerVersion: 1 },
      // Both sets are of a release before 0.26.0, which names none.
      undefined,
   );

describe("the judge over contracts from v0.25.0", () => {
   const contracts = json("contracts.v0.25.0.json") as Record<string, unknown>;
   const catalog = json("catalog.json") as Record<
      string,
      { columns: { name: string; nativeType: string }[] }
   >;
   for (const [dialect, { columns }] of Object.entries(catalog)) {
      it(`breaks no ${dialect} input whose table did not change`, () => {
         const { inputs } = decodeContract(contracts[dialect]);
         expect(inputs.length).toBeGreaterThan(0);
         for (const input of inputs) {
            const asCaptured = input.columns.map((c) => malloysOf(c.name, c));
            expect(judged(input, dialect, columns, asCaptured)).toEqual({
               state: "bound",
               widened: [],
            });
         }
      });
   }
});
