// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The binding check, in observe mode (docs/inputs.md, §4): a version loaded
// against its contract holds each input to it and reports what changed,
// with the Appendix A codes, and refuses nothing.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { FixedConnectionMap, MalloyConfig } from "@malloydata/malloy";
import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { logger } from "../../logger";
import { packageFromFolder } from "../package/load_package";
import type { Package } from "../package/package";
import {
   usePackageLoadPool,
   writeTempPackage,
} from "../../test_helpers/temp_package";
import {
   checkDeclaredPrecision,
   checkIncomplete,
   checkInferred,
   checkReadInput,
   declaredDrafts,
   extractUnavailableFinding,
   incompleteInputCount,
   inputCheckMode,
   loadFindingId,
   nothingServable,
   setInputCheckModeForTests,
   statusFinding,
   type LoadFinding,
} from "./binding_check";
import { nativeChange } from "./native_relation";
import type { PackageLoadInputs, VersionContract } from "./contract";
import { typeDeclaration } from "../materialization";
import { withSettings } from "../../test_helpers/settings_env";

usePackageLoadPool();

const temp = writeTempPackage(
   {
      "orders.malloy": `##! experimental.virtual_source
type: EventT is { n :: number, s :: string }
source: orders is duckdb.table('data/orders.parquet')
source: events is duckdb.virtual('data/events.parquet')::EventT
source: gone is duckdb.table('data/gone.parquet')
`,
   },
   { name: "shop" },
);
const data = path.join(temp.dir, "data");
const loaded: Package[] = [];
let writer: DuckDBConnection;

/** Write `select` to `data/<name>.parquet`. */
async function parquet(name: string, select: string): Promise<void> {
   await writer.runSQL(
      `COPY (${select}) TO '${path.join(data, `${name}.parquet`)}' (FORMAT PARQUET)`,
   );
}

async function load(inputs?: PackageLoadInputs): Promise<Package> {
   const pkg = await packageFromFolder({
      environmentName: "env",
      packageName: "shop",
      packagePath: temp.dir,
      connections: new MalloyConfig({ connections: {} }),
      versionId: "1.0.0",
      ...(inputs ? { inputs } : {}),
   });
   loaded.push(pkg);
   return pkg;
}

const codes = (findings: readonly LoadFinding[], handle: string) =>
   findings
      .filter((f) => f.detail?.virtualName === handle)
      .map((f) => [f.code, f.severity, f.detail?.tableColumns])
      .sort();

let contract: VersionContract;
// A table read's handle is its table path as Malloy canonicalizes it.
const ORDERS = "'data/orders.parquet'";
const GONE = "'data/gone.parquet'";

beforeAll(async () => {
   fs.mkdirSync(data, { recursive: true });
   writer = new DuckDBConnection("writer", ":memory:");
   await parquet(
      "orders",
      "SELECT 1::INTEGER AS id, 2.5::DECIMAL(10,2) AS amount, 'x' AS region, 1.5::DOUBLE AS rate",
   );
   await parquet("events", "SELECT 1::INTEGER AS n, 'a' AS s");
   await parquet("gone", "SELECT 1 AS k");
   contract = (await load()).getInputContract()!;
});

afterAll(async () => {
   for (const p of loaded) await p.releaseConnections();
   await writer.close();
   temp.cleanup();
});

describe("the binding check, observe mode", () => {
   beforeAll(() => setInputCheckModeForTests("observe"));
   afterAll(() => setInputCheckModeForTests(undefined));

   it("enforces by default, and observes with refuseOnDrift off", () => {
      setInputCheckModeForTests(undefined);
      try {
         expect(inputCheckMode()).toBe("enforce");
         expect(
            withSettings({ env: { PUBLISHER_REFUSE_ON_DRIFT: "false" } }, () =>
               inputCheckMode(),
            ),
         ).toBe("observe");
      } finally {
         setInputCheckModeForTests("observe");
      }
   });

   it("finds nothing when the inputs match their contract", async () => {
      const pkg = await load({ contract });
      expect(pkg.getInputFindings()).toEqual([]);
      expect(
         pkg.inputsAnswer().inputs?.every((r) => r.findings?.length === 0),
      ).toBe(true);
   });

   it("reports each change with its code, and refuses nothing", async () => {
      await parquet(
         "orders",
         // id widened, amount widened, region retyped, rate dropped.
         "SELECT 1::BIGINT AS id, 2.5::DECIMAL(18,2) AS amount, 7 AS region",
      );
      await parquet("events", "SELECT 9007199254740993::BIGINT AS n");
      try {
         const pkg = await load({ contract });
         const findings = pkg.getInputFindings();
         expect(codes(findings, ORDERS)).toEqual([
            ["load-type-field-mismatch", "error", ["region"]],
            ["load-type-field-missing", "error", ["rate"]],
            ["load-type-field-widened", "warn", ["id", "amount"]],
         ]);
         // The declared type, checked by its check file: s is gone, and a
         // declared number reads a bigint.
         const events = findings.filter(
            (f) => f.detail?.virtualName === "data/events.parquet",
         );
         expect(events.map((f) => f.code).sort()).toEqual([
            "load-type-field-missing",
            "load-type-field-precision",
         ]);
         const missing = events.find(
            (f) => f.code === "load-type-field-missing",
         )!;
         expect(missing.detail?.contractOrigin).toBe("declared");
         expect(missing.detail?.compilerCode).toBe("user-type-field-missing");
         // Each names its source, provider and contract's origin.
         const first = findings[0];
         expect(first.location?.sourceName).toBeDefined();
         expect(first.detail?.provider).toBe("runtime-default");
         expect(first.phase).toBe("load");
         // Observe mode: the version loaded and serves every source.
         expect(
            pkg
               .getModel("orders.malloy")!
               .getSources()
               ?.map((s) => s.name)
               .sort(),
         ).toEqual(["events", "gone", "orders"]);
         // The load's answer carries them on each input's row.
         const row = pkg
            .inputsAnswer()
            .inputs?.find((r) => r.handle === ORDERS);
         expect(row?.findings?.map((f) => f.code).sort()).toEqual([
            "load-type-field-mismatch",
            "load-type-field-missing",
            "load-type-field-widened",
         ]);
      } finally {
         await parquet(
            "orders",
            "SELECT 1::INTEGER AS id, 2.5::DECIMAL(10,2) AS amount, 'x' AS region, 1.5::DOUBLE AS rate",
         );
         await parquet("events", "SELECT 1::INTEGER AS n, 'a' AS s");
         await parquet("gone", "SELECT 1 AS k");
      }
   });
});

describe("a declared input over a warm schema cache", () => {
   beforeAll(() => setInputCheckModeForTests("observe"));
   afterAll(() => setInputCheckModeForTests(undefined));

   it("reports a declared number that became a string, read live past the cache", async () => {
      const dir = writeTempPackage(
         {
            "c.malloy": `##! experimental.virtual_source
type: T is { n :: number }
source: s is wh.virtual('t')::T
`,
         },
         { name: "warm" },
      );
      const wh = new DuckDBConnection("wh", path.join(dir.dir, "wh.db"));
      await wh.runSQL("CREATE TABLE t AS SELECT 1::INTEGER AS n");
      const config = () => {
         const c = new MalloyConfig({ connections: {} });
         c.wrapConnections(
            () => new FixedConnectionMap(new Map([["wh", wh]]), "wh"),
         );
         return c;
      };
      const loadWarm = async (inputs?: PackageLoadInputs) => {
         const pkg = await packageFromFolder({
            environmentName: "env",
            packageName: "warm",
            packagePath: dir.dir,
            connections: config(),
            versionId: "1.0.0",
            ...(inputs ? { inputs } : {}),
         });
         loaded.push(pkg);
         return pkg;
      };
      try {
         const captured = (await loadWarm()).getInputContract()!;
         // A load with the contract warms the worker's schema cache.
         expect(
            (await loadWarm({ contract: captured })).getInputFindings(),
         ).toEqual([]);
         await wh.runSQL("ALTER TABLE t ALTER n TYPE VARCHAR");
         const pkg = await loadWarm({ contract: captured });
         expect(
            pkg
               .getInputFindings()
               .filter((f) => f.detail?.virtualName === "t")
               .map((f) => f.code),
         ).toContain("load-type-field-mismatch");
      } finally {
         await wh.close();
         dir.cleanup();
      }
   });
});

describe("two declarations of one virtual() handle", () => {
   it("warns load-virtual-type-conflict when they type a column differently", async () => {
      const dir = writeTempPackage(
         {
            "v.malloy": `##! experimental.virtual_source
type: A is { n :: number, s :: string }
type: B is { n :: string }
source: a is duckdb.virtual('data/events.parquet')::A
source: b is duckdb.virtual('data/events.parquet')::B
`,
         },
         { name: "conflict" },
      );
      try {
         const pkg = await packageFromFolder({
            environmentName: "env",
            packageName: "conflict",
            packagePath: dir.dir,
            connections: new MalloyConfig({ connections: {} }),
            versionId: "1.0.0",
         });
         loaded.push(pkg);
         const conflicts = pkg
            .getInputFindings()
            .filter((f) => f.code === "load-virtual-type-conflict");
         expect(conflicts.map((f) => f.location?.sourceName).sort()).toEqual([
            "a",
            "b",
         ]);
         expect(conflicts[0].severity).toBe("warn");
         expect(conflicts[0].detail?.tableColumns).toEqual(["n"]);
      } finally {
         dir.cleanup();
      }
   });
});

describe("a column the table gained after publish", () => {
   it("is reported as info, naming the column, on the load's answer", async () => {
      await parquet(
         "orders",
         "SELECT 1::INTEGER AS id, 2.5::DECIMAL(10,2) AS amount, 'x' AS region, 1.5::DOUBLE AS rate, 'n' AS note",
      );
      // A declared contract names its columns on purpose: a column outside
      // its type is never one.
      await parquet("events", "SELECT 1::INTEGER AS n, 'a' AS s, 2 AS extra");
      const warn = spyOn(logger, "warn");
      try {
         const pkg = await load({ contract });
         const findings = pkg.getInputFindings();
         expect(
            findings.map((f) => [
               f.code,
               f.severity,
               f.cause,
               f.detail?.virtualName,
               f.detail?.columnsAdded,
            ]),
         ).toEqual([
            ["load-input-columns-added", "info", "origin", ORDERS, ["note"]],
         ]);
         expect(findings[0].why).toContain("publish a new version to serve it");
         expect(findings[0].why).toContain("note");
         // Not a mismatch: the load's warning counts no info finding.
         expect(
            warn.mock.calls.filter((c) =>
               String(c[0]).includes("do not match its contract"),
            ),
         ).toEqual([]);
         const row = pkg
            .inputsAnswer()
            .inputs?.find((r) => r.handle === ORDERS);
         expect(row?.findings?.map((f) => f.detail?.columnsAdded)).toEqual([
            ["note"],
         ]);
      } finally {
         warn.mockRestore();
         await parquet(
            "orders",
            "SELECT 1::INTEGER AS id, 2.5::DECIMAL(10,2) AS amount, 'x' AS region, 1.5::DOUBLE AS rate",
         );
         await parquet("events", "SELECT 1::INTEGER AS n, 'a' AS s");
      }
   });

   it("is never reported to a source that reads the table through a declared type", async () => {
      const typed = writeTempPackage(
         {
            "t.malloy": `##! experimental.virtual_source
type: ItemT is { id :: number }
source: typed is duckdb.table('data/items.parquet')::ItemT
source: plain is duckdb.table('data/stock.parquet')
`,
         },
         { name: "typed" },
      );
      const dir = path.join(typed.dir, "data");
      fs.mkdirSync(dir, { recursive: true });
      const write = (name: string, select: string) =>
         writer.runSQL(
            `COPY (${select}) TO '${path.join(dir, `${name}.parquet`)}' (FORMAT PARQUET)`,
         );
      const create = (inputs?: PackageLoadInputs) =>
         packageFromFolder({
            environmentName: "env",
            packageName: "typed",
            packagePath: typed.dir,
            connections: new MalloyConfig({ connections: {} }),
            versionId: "1.0.0",
            ...(inputs ? { inputs } : {}),
         }).then((p) => {
            loaded.push(p);
            return p;
         });
      try {
         await write("items", "SELECT 1::INTEGER AS id, 'x' AS label");
         await write("stock", "SELECT 1::INTEGER AS id");
         const captured = (await create()).getInputContract()!;
         await write(
            "items",
            "SELECT 1::INTEGER AS id, 'x' AS label, 2 AS qty",
         );
         await write("stock", "SELECT 1::INTEGER AS id, 2 AS qty");
         const findings = (
            await create({ contract: captured })
         ).getInputFindings();
         expect(
            findings.map((f) => [
               f.code,
               f.location?.sourceName,
               f.detail?.columnsAdded,
            ]),
         ).toEqual([["load-input-columns-added", "plain", ["qty"]]]);
      } finally {
         typed.cleanup();
      }
   });

   it("is still reported to a source that also reads the table plainly, by the same name in another file", async () => {
      // `items` is read through `::ItemT` in one file and plainly in
      // another, by a source named `items` in both.
      const pkg = writeTempPackage(
         {
            "a.malloy": `##! experimental.virtual_source
type: ItemT is { id :: number }
source: items is duckdb.table('data/items.parquet')::ItemT
`,
            "b.malloy": "source: items is duckdb.table('data/items.parquet')\n",
         },
         { name: "twice" },
      );
      const dir = path.join(pkg.dir, "data");
      fs.mkdirSync(dir, { recursive: true });
      const write = (select: string) =>
         writer.runSQL(
            `COPY (${select}) TO '${path.join(dir, "items.parquet")}' (FORMAT PARQUET)`,
         );
      const create = (inputs?: PackageLoadInputs) =>
         packageFromFolder({
            environmentName: "env",
            packageName: "twice",
            packagePath: pkg.dir,
            connections: new MalloyConfig({ connections: {} }),
            versionId: "1.0.0",
            ...(inputs ? { inputs } : {}),
         }).then((p) => {
            loaded.push(p);
            return p;
         });
      try {
         await write("SELECT 1::INTEGER AS id, 'x' AS label");
         const captured = (await create()).getInputContract()!;
         await write("SELECT 1::INTEGER AS id, 'x' AS label, 2 AS qty");
         const findings = (
            await create({ contract: captured })
         ).getInputFindings();
         expect(
            findings.map((f) => [
               f.code,
               f.location?.sourceName,
               f.detail?.columnsAdded,
            ]),
         ).toEqual([["load-input-columns-added", "items", ["qty"]]]);
      } finally {
         pkg.cleanup();
      }
   });

   const input = {
      connectionName: "wh",
      handle: "orders",
      kind: "table" as const,
      origin: "inferred" as const,
      // The version reads only `id`; the table had `memo` too at capture.
      columns: [{ name: "id", type: "string" }],
      schema: {
         fields: [
            { name: "id", type: "string" },
            { name: "memo", type: "string" },
         ],
      },
   };
   const live = (...names: string[]) => ({
      schema: { fields: names.map((name) => ({ name, type: "string" })) },
   });

   it("is nothing when the table is as captured, columns the version never read included", () => {
      expect(checkInferred(input, live("id", "memo"), ["s"])).toEqual([]);
   });

   it("is each column the captured schema did not have, in the table's order", () => {
      const [finding, ...rest] = checkInferred(
         input,
         live("zeta", "id", "memo", "alpha"),
         ["s"],
      );
      expect(rest).toEqual([]);
      expect(finding.code).toBe("load-input-columns-added");
      expect(finding.detail?.columnsAdded).toEqual(["zeta", "alpha"]);
      // Its contract columns are untouched.
      expect(finding.detail?.tableColumns).toBeUndefined();
   });

   it("leaves a dropped column to load-type-field-missing", () => {
      expect(
         checkInferred(input, live("memo"), ["s"]).map((f) => [
            f.code,
            f.detail?.tableColumns,
         ]),
      ).toEqual([["load-type-field-missing", ["id"]]]);
      // A column the version never read, dropped: nothing.
      expect(checkInferred(input, live("id"), ["s"])).toEqual([]);
   });

   it("says what to write when DuckDB SQL picks its columns by a pattern", () => {
      const why = (selectStr: string, dialect: string) =>
         checkInferred(
            {
               ...input,
               kind: "sql",
               selectStr,
               schema: { ...input.schema, dialect },
            },
            live("memo"),
            ["s"],
         )[0].why;
      const picks = "SELECT * ~ 'memo|id' FROM t";
      expect(why(picks, "duckdb")).toContain("write `COLUMNS('x')` instead");
      expect(why(picks, "postgres")).not.toContain("COLUMNS");
      expect(why("SELECT * FROM t", "duckdb")).not.toContain("COLUMNS");
   });

   it("says to name the expression when DuckDB SQL left the column unnamed", () => {
      const why = (name: string, publisher: string, dialect = "duckdb") =>
         checkInferred(
            {
               ...input,
               kind: "sql",
               selectStr: "SELECT trim(n) FROM t",
               columns: [{ name, type: "string" }],
               schema: { dialect, fields: [{ name, type: "string" }] },
            },
            live('"trim"(n)'),
            ["s"],
            [],
            { publisher },
         )[0].why;
      const old = 'main."trim"(n)';
      const says = "give the expression a name, as in `trim(name) AS name`";
      expect(why(old, "0.29.6")).toContain(says);
      expect(why("order-id", "0.29.6")).not.toContain(says);
      // The table's own change, not the release's.
      expect(why(old, "0.30.0")).not.toContain(says);
      expect(why(old, "0.29.6", "postgres")).not.toContain(says);
   });

   it("is not a column whose name only changed case", () => {
      expect(checkInferred(input, live("ID", "Memo"), ["s"])).toEqual([]);
   });

   it("is a column that differs only in case from one still there", () => {
      expect(
         checkInferred(input, live("id", "Id", "memo"), ["s"]).map((f) => [
            f.code,
            f.detail?.columnsAdded,
         ]),
      ).toEqual([["load-input-columns-added", ["Id"]]]);
   });
});

describe("the binding check, enforced", () => {
   it("reports a missing table on a version that compiles from its contract", async () => {
      // The version compiles from its contract and the check names the table.
      fs.rmSync(path.join(data, "gone.parquet"));
      setInputCheckModeForTests("enforce");
      try {
         const pkg = await load({ contract });
         expect(codes(pkg.getInputFindings(), GONE)).toEqual([
            ["load-table-missing", "error", undefined],
         ]);
      } finally {
         setInputCheckModeForTests(undefined);
         await parquet("gone", "SELECT 1 AS k");
      }
   });
});

describe("the binding check's rules", () => {
   it("tells a widening from a change", () => {
      expect(nativeChange("INTEGER", "BIGINT")).toBe("widened");
      expect(nativeChange("BIGINT", "INTEGER")).toBe("changed");
      expect(nativeChange("DECIMAL(10,2)", "DECIMAL(18,2)")).toBe("widened");
      expect(nativeChange("DECIMAL(10,2)", "DECIMAL(10,4)")).toBe("changed");
      expect(nativeChange("DECIMAL(18,2)", "DOUBLE")).toBe("changed");
      expect(nativeChange("FLOAT", "DOUBLE")).toBe("widened");
      expect(nativeChange("decimal(10, 2)", "DECIMAL(10,2)")).toBe("same");
   });

   it("judges a widening by the one rule the materialization bind uses", () => {
      // Each is a lossless widening (lossless_widening.ts), never a mismatch.
      for (const [from, to] of [
         ["VARCHAR(50)", "VARCHAR(100)"],
         ["INTEGER", "DECIMAL(38,0)"],
         ["INTEGER", "DOUBLE"],
         ["NUMBER(10,2)", "NUMBER(12,2)"],
         ["real", "double precision"],
         ["UINTEGER", "BIGINT"],
      ]) {
         expect(nativeChange(from, to)).toBe("widened");
      }
      expect(nativeChange("VARCHAR(100)", "VARCHAR(50)")).toBe("changed");
      expect(nativeChange("CHAR(5)", "VARCHAR(5)")).toBe("changed");
   });

   it("hashes a finding's id as the published test vector says", () => {
      expect(
         loadFindingId({
            environment: "prod",
            package: "sales",
            versionId: "1.4.0",
            scope: "source",
            code: "load-compile-failed",
            subject: "orders",
            location: { file: "orders.malloy", line: 8, character: 0 },
         }),
      ).toBe("3f8966d3fcfcbad3");
   });

   it("declares a sql native column in the check file's type, quoted", () => {
      expect(
         typeDeclaration({
            typeName: "chk_0_type",
            columns: [
               { name: "n", type: "", declaredType: "number" },
               { name: "j", type: "JSON", sqlNative: true },
            ],
         }),
      ).toBe("type: chk_0_type is {\n   n::number,\n   j::'JSON'\n}");
   });

   it("sees a change inside a record", () => {
      const record = (childType: string) => ({
         fields: [
            {
               name: "payload",
               type: "record",
               join: "one",
               fields: [{ name: "child", type: childType }],
            },
         ],
      });
      const input = {
         connectionName: "lake",
         handle: "sql:q",
         kind: "sql" as const,
         origin: "inferred" as const,
         columns: [{ name: "payload", type: "record" }],
         wholeRelation: true as const,
         schema: record("number"),
      };
      expect(checkInferred(input, { schema: record("number") }, ["s"])).toEqual(
         [],
      );
      expect(
         checkInferred(input, { schema: record("string") }, ["s"]).map(
            (f) => f.code,
         ),
      ).toEqual(["load-type-field-mismatch"]);
   });

   it("finds nothing for a record column whose name only changed case, and still sees a member's change", () => {
      const record = (name: string, member: string) => ({
         fields: [
            {
               name,
               type: "record",
               join: "one",
               fields: [{ name: member, type: "number" }],
            },
         ],
      });
      const input = {
         connectionName: "lake",
         handle: "sql:q",
         kind: "sql" as const,
         origin: "inferred" as const,
         columns: [{ name: "Payload", type: "record" }],
         wholeRelation: true as const,
         schema: record("Payload", "child"),
      };
      expect(
         checkInferred(input, { schema: record("payload", "child") }, ["s"]),
      ).toEqual([]);
      expect(
         checkInferred(input, { schema: record("payload", "other") }, [
            "s",
         ]).map((f) => f.code),
      ).toContain("load-type-field-mismatch");
   });

   it("redacts a declared input's compile message before it reaches a finding", () => {
      const [draft] = declaredDrafts(
         {
            connectionName: "wh",
            handle: "amounts",
            kind: "virtual",
            origin: "declared",
            columns: [{ name: "amt", type: "number" }],
         },
         [
            {
               code: "user-type-type-mismatch",
               message:
                  "could not read postgres://reader:hunter2@db.example/warehouse",
            },
         ],
         ["s"],
      );
      expect(draft.why).toContain("could not read");
      expect(draft.why).not.toContain("hunter2");
   });

   it("warns a declared number over a wide Snowflake NUMBER, not a narrow one", () => {
      const input = {
         connectionName: "wh",
         handle: "amounts",
         kind: "virtual" as const,
         origin: "declared" as const,
         columns: [{ name: "amt", type: "number" }],
      };
      const live = (native: string) => ({
         schema: {
            fields: [{ name: "amt", type: "number", numberType: "float" }],
         },
         nativeTypes: new Map([["amt", native]]),
      });
      expect(
         checkDeclaredPrecision(input, live("NUMBER(38,2)"), ["s"]).map(
            (f) => f.code,
         ),
      ).toEqual(["load-type-field-precision"]);
      expect(
         checkDeclaredPrecision(input, live("NUMBER(10,2)"), ["s"]),
      ).toEqual([]);
   });

   it("warns a declared number over BigQuery's NUMERIC and BIGNUMERIC, not a narrow decimal", () => {
      const input = {
         connectionName: "bq",
         handle: "amounts",
         kind: "virtual" as const,
         origin: "declared" as const,
         columns: [{ name: "amt", type: "number" }],
      };
      const live = (native: string) => ({
         schema: {
            fields: [{ name: "amt", type: "number", numberType: "float" }],
         },
         nativeTypes: new Map([["amt", native]]),
      });
      for (const wide of ["NUMERIC", "BIGNUMERIC", "BIGNUMERIC(50, 10)"]) {
         expect(
            checkDeclaredPrecision(input, live(wide), ["s"]).map((f) => f.code),
         ).toEqual(["load-type-field-precision"]);
      }
      for (const narrow of ["NUMERIC(10, 2)", "BIGNUMERIC(12, 2)"]) {
         expect(checkDeclaredPrecision(input, live(narrow), ["s"])).toEqual([]);
      }
   });

   it("never reads a live native type a contract could not hold as unchanged", () => {
      const input = {
         connectionName: "wh",
         handle: "t",
         kind: "table" as const,
         origin: "inferred" as const,
         columns: [
            {
               name: "mood",
               type: "sql native",
               nativeType: "ENUM('a', 'b')",
            },
         ],
      };
      const live = (native: string) => ({
         schema: { fields: [{ name: "mood", type: "sql native" }] },
         nativeTypes: new Map([["mood", native]]),
      });
      expect(checkInferred(input, live("ENUM('a', 'b')"), ["s"])).toEqual([]);
      // A label with a backslash, and a type past the length a contract
      // holds: neither is kept on the column, both still compared.
      for (const changed of [
         "ENUM('a', 'b\\c')",
         `ENUM(${"'x', ".repeat(200)}'y')`,
      ]) {
         expect(
            checkInferred(input, live(changed), ["s"]).map((f) => f.code),
         ).toEqual(["load-type-field-mismatch"]);
      }
   });

   it("sees a change inside an array of records", () => {
      // An array of records keeps its members on the array's own `fields`.
      const records = (childType: string) => ({
         fields: [
            {
               name: "items",
               type: "array",
               join: "many",
               elementTypeDef: { type: "record_element" },
               fields: [{ name: "child", type: childType }],
            },
         ],
      });
      const input = {
         connectionName: "lake",
         handle: "sql:q",
         kind: "sql" as const,
         origin: "inferred" as const,
         columns: [{ name: "items", type: "array" }],
         wholeRelation: true as const,
         schema: records("number"),
      };
      expect(
         checkInferred(input, { schema: records("number") }, ["s"]),
      ).toEqual([]);
      expect(
         checkInferred(input, { schema: records("string") }, ["s"]).map(
            (f) => f.code,
         ),
      ).toEqual(["load-type-field-mismatch"]);
   });
});

describe("the incomplete-inputs count", () => {
   it("counts each input once, however many sources read it", () => {
      const input = {
         connectionName: "duckdb",
         handle: "orders",
         kind: "table" as const,
         origin: "inferred" as const,
         columns: [],
      };
      const finished = (drafts: ReturnType<typeof checkIncomplete>) =>
         drafts.map(
            (d, i) =>
               ({
                  ...d,
                  id: String(i),
                  phase: "load",
                  detectedAt: "t",
               }) as LoadFinding,
         );
      const two = finished(checkIncomplete(input, ["structure"], ["a", "b"]));
      expect(two).toHaveLength(2);
      expect(incompleteInputCount(two)).toBe(1);
      // A declared read of the same handle is another input.
      const declared = finished(
         checkIncomplete(
            { ...input, kind: "virtual", origin: "declared" },
            ["structure"],
            ["c"],
         ),
      );
      expect(incompleteInputCount([...two, ...declared])).toBe(2);
   });
});

describe("a version with nothing servable, as /status reports it", () => {
   it("keeps its own wording, not a read failure's", () => {
      const draft = nothingServable();
      const reported = statusFinding({
         ...draft,
         id: "f",
         phase: "load",
         detectedAt: "t",
      } as LoadFinding);
      expect(reported.message).toBe(draft.message);
      expect(reported.why).toBe(draft.why);
      expect(reported.why).not.toContain("grant");
   });
});

describe("a contract captured on DuckDB 1.x, checked on 2.0", () => {
   // DuckDB 2.0 reports an untyped NULL column as "NULL" where 1.x reported
   // INTEGER; read as 1.x's, so an upgrade refuses no source.
   it("reads 2.0's \"NULL\" as 1.x's INTEGER, alone, in an array and in a struct", () => {
      expect(nativeChange("INTEGER", '"NULL"')).toBe("same");
      expect(nativeChange('"NULL"', "INTEGER")).toBe("same");
      expect(nativeChange("INTEGER[]", '"NULL"[]')).toBe("same");
      expect(nativeChange("STRUCT(x INTEGER)", 'STRUCT(x "NULL")')).toBe(
         "same",
      );
      expect(nativeChange("VARCHAR", '"NULL"')).toBe("changed");
      expect(
         nativeChange("MAP(VARCHAR, INTEGER)", 'MAP(VARCHAR, "NULL")'),
      ).toBe("same");
   });

   it('keeps an enum label or a member named "NULL" as written', () => {
      expect(nativeChange("ENUM('INTEGER')", `ENUM('"NULL"')`)).toBe("changed");
      expect(
         nativeChange('STRUCT("NULL" VARCHAR)', "STRUCT(INTEGER VARCHAR)"),
      ).toBe("changed");
      expect(nativeChange(`ENUM('"NULL"', 'b')`, `ENUM('"NULL"', 'b')`)).toBe(
         "same",
      );
   });

   it('finds nothing for a column 1.x captured as an integer that 2.0 reports as sql native "NULL"', () => {
      const input = {
         connectionName: "duckdb",
         handle: "sql:s",
         kind: "sql" as const,
         origin: "inferred" as const,
         columns: [
            {
               name: "n",
               type: "number",
               numberKind: "integer" as const,
               nativeType: "INTEGER",
            },
         ],
         wholeRelation: true as const,
         schema: {
            fields: [{ name: "n", type: "number", numberType: "integer" }],
         },
      };
      const live = {
         schema: {
            fields: [{ name: "n", type: "sql native", rawType: '"NULL"' }],
         },
      };
      expect(checkInferred(input, live, ["s"])).toEqual([]);
      const changed = {
         schema: { fields: [{ name: "n", type: "string" }] },
      };
      expect(checkInferred(input, changed, ["s"]).map((f) => f.code)).toEqual([
         "load-type-field-mismatch",
      ]);
   });
});

describe("a check that could not read all of an input", () => {
   it("warns load-check-incomplete, naming what it did not read, and refuses nothing", () => {
      const input = {
         connectionName: "duckdb",
         handle: "orders",
         kind: "table" as const,
         origin: "inferred" as const,
         columns: [],
      };
      const [finding] = checkIncomplete(input, ["native"], ["orders"]);
      expect(finding.code).toBe("load-check-incomplete");
      expect(finding.severity).toBe("warn");
      expect(finding.why).toContain("its native types");
      expect(finding.detail?.virtualName).toBe("orders");
   });

   it("compares nothing of an inferred input whose native types were not read, so it refuses nothing", () => {
      const input = {
         connectionName: "duckdb",
         handle: "orders",
         kind: "table" as const,
         origin: "inferred" as const,
         columns: [{ name: "amount", type: "number" as const }],
      };
      // Its columns were read and `amount` now reads as a string, but its
      // native types were not: the check did not finish, so the handle
      // keeps its verdict (decided item 24).
      const live = {
         schema: { fields: [{ name: "amount", type: "string" }] },
         incomplete: ["native" as const],
      };
      const checked = checkReadInput(input, live, ["orders"], ["orders"]);
      expect(checked.findings.map((f) => f.code)).toEqual([
         "load-check-incomplete",
      ]);
      expect(checked.declared).toBe(false);
      // Read whole, the same change is drift.
      expect(
         checkReadInput(
            input,
            { schema: live.schema },
            ["orders"],
            ["orders"],
         ).findings.map((f) => f.code),
      ).toEqual(["load-type-field-mismatch"]);
   });
});

describe("a capture the contract decoder would refuse", () => {
   /** A `.sql()` source whose one column nests `depth` records deep. */
   async function loadNested(depth: number): Promise<Package> {
      let value = "1";
      for (let i = 0; i < depth; i++) value = `{'a': ${value}}`;
      const pkg = writeTempPackage(
         { "m.malloy": `source: s is duckdb.sql("SELECT ${value} AS s")\n` },
         { name: `nested${depth}` },
      );
      try {
         const loaded = await packageFromFolder({
            environmentName: "env",
            packageName: `nested${depth}`,
            packagePath: pkg.dir,
            connections: new MalloyConfig({ connections: {} }),
            versionId: "1.0.0",
         });
         await loaded.releaseConnections();
         return loaded;
      } finally {
         pkg.cleanup();
      }
   }

   it("is left out of the capture, and the load stands (a leaf 33 records deep)", async () => {
      expect((await loadNested(32)).getInputContract()?.inputs.length).toBe(1);
      // The input a stored contract could not hold is left out, and compiles
      // live, rather than make the whole contract unreadable.
      expect(
         (await loadNested(33)).getInputContract()?.inputs.length ?? 0,
      ).toBe(0);
   });
});

describe("a capture's surface", () => {
   it("is every column a source holds when the package has no query boundary (explores: [])", async () => {
      const pkg = writeTempPackage(
         {
            "m.malloy": `source: t is duckdb.table('orders.parquet')\n`,
         },
         { manifest: { name: "open", explores: [] } },
      );
      fs.copyFileSync(
         path.join(data, "orders.parquet"),
         path.join(pkg.dir, "orders.parquet"),
      );
      try {
         const loaded = await packageFromFolder({
            environmentName: "env",
            packageName: "open",
            packagePath: pkg.dir,
            connections: new MalloyConfig({ connections: {} }),
            versionId: "1.0.0",
         });
         await loaded.releaseConnections();
         const table = loaded
            .getInputContract()
            ?.inputs.find((i) => i.kind === "table");
         // The query route admits `t` by name, so each of its columns is one
         // a caller may select.
         expect(table?.columns.map((c) => c.name).sort()).toEqual([
            "amount",
            "id",
            "rate",
            "region",
         ]);
      } finally {
         pkg.cleanup();
      }
   });
});

describe("case-variant column names", () => {
   it("match by exact name first, so an unchanged schema reports nothing", () => {
      const schema = {
         fields: [
            { name: "Id", type: "string" },
            { name: "id", type: "number", numberType: "integer" },
         ],
      };
      const input = {
         connectionName: "lake",
         handle: "t",
         kind: "table" as const,
         origin: "inferred" as const,
         columns: [
            { name: "Id", type: "string" },
            { name: "id", type: "number", numberKind: "integer" as const },
         ],
         schema,
      };
      expect(checkInferred(input, { schema }, ["s"])).toEqual([]);
      // `Id` dropped: `id` does not stand in for it.
      expect(
         checkInferred(input, { schema: { fields: [schema.fields[1]] } }, [
            "s",
         ]).map((f) => f.code),
      ).toEqual(["load-type-field-missing"]);
   });

   it("never folds two contract columns onto one live column", () => {
      const field = (name: string) => ({ name, type: "string" });
      const input = {
         connectionName: "lake",
         handle: "t",
         kind: "table" as const,
         origin: "inferred" as const,
         columns: [
            { name: "Id", type: "string" },
            { name: "id", type: "string" },
         ],
         schema: { fields: [field("Id"), field("id")] },
      };
      // Only `ID` is left: neither `Id` nor `id` may take it, so it is a
      // column the table gained.
      expect(
         checkInferred(input, { schema: { fields: [field("ID")] } }, ["s"]).map(
            (f) => [f.code, f.detail?.tableColumns ?? f.detail?.columnsAdded],
         ),
      ).toEqual([
         ["load-type-field-missing", ["Id", "id"]],
         ["load-input-columns-added", ["ID"]],
      ]);
   });
});

describe("a stored contract", () => {
   it("is unreadable with a column whose native type is not a string", async () => {
      const { decodeContract, ContractUnreadableError } = await import(
         "./contract"
      );
      const contract = (nativeType: unknown) => ({
         formatVersion: 1,
         capturedAt: "2026-01-01T00:00:00.000Z",
         inputs: [
            {
               connectionName: "lake",
               handle: "t",
               kind: "table",
               origin: "inferred",
               columns: [{ name: "id", type: "number", nativeType }],
               schema: {
                  type: "table",
                  name: "t",
                  dialect: "duckdb",
                  connection: "lake",
                  tablePath: "t",
                  fields: [{ name: "id", type: "number" }],
               },
            },
         ],
      });
      // The same contract with a text native type decodes: only the
      // native type makes it unreadable.
      expect(() => decodeContract(contract("INTEGER"))).not.toThrow();
      expect(() => decodeContract(contract(7))).toThrow(
         /columns is not a list of named, typed columns/,
      );
      expect(() => decodeContract(contract(7))).toThrow(
         ContractUnreadableError,
      );
   });

   it("is unreadable with a number kind that is not a string", async () => {
      const { decodeContract } = await import("./contract");
      const contract = (numberType: unknown) => ({
         formatVersion: 1,
         capturedAt: "2026-01-01T00:00:00.000Z",
         inputs: [
            {
               connectionName: "lake",
               handle: "t",
               kind: "table",
               origin: "inferred",
               columns: [{ name: "id", type: "number" }],
               schema: {
                  type: "table",
                  name: "t",
                  dialect: "duckdb",
                  connection: "lake",
                  tablePath: "t",
                  fields: [{ name: "id", type: "number", numberType }],
               },
            },
         ],
      });
      expect(() => decodeContract(contract("integer"))).not.toThrow();
      expect(() => decodeContract(contract(["integer"]))).toThrow(
         /unknown number kind/,
      );
      expect(() =>
         decodeContract(contract({ toString: "not callable" })),
      ).toThrow(/unknown number kind/);
   });

   it("takes a declared input's columns from its type's fields", async () => {
      const { decodeContract } = await import("./contract");
      const decoded = decodeContract({
         formatVersion: 1,
         capturedAt: "2026-01-01T00:00:00.000Z",
         inputs: [
            {
               connectionName: "lake",
               handle: "events",
               kind: "virtual",
               origin: "declared",
               columns: [],
               schema: {
                  fields: [{ name: "n", type: "number", numberType: "bigint" }],
               },
            },
         ],
      });
      expect(decoded.inputs[0].columns).toEqual([
         expect.objectContaining({ name: "n", type: "number" }),
      ]);
   });
});

describe("load-contract-large", () => {
   const input = (origin: "declared" | "inferred", n: number) => ({
      connectionName: "lake",
      handle: `${origin}_t`,
      kind: origin === "declared" ? ("virtual" as const) : ("table" as const),
      origin,
      columns: Array.from({ length: n }, (_, i) => ({
         name: `c${i}`,
         type: "number",
      })),
   });
   const contract = (inputs: ReturnType<typeof input>[]) => ({
      formatVersion: 1 as const,
      capturedAt: "2026-01-01T00:00:00.000Z",
      inputs,
   });

   it("counts inferred contracts only", async () => {
      const { contractLarge } = await import("./binding_check");
      // A large declared type is the author's own size: no warning.
      expect(
         contractLarge(
            contract([input("declared", 50), input("inferred", 5)]),
            10,
         ),
      ).toBeUndefined();
      const large = contractLarge(
         contract([input("declared", 50), input("inferred", 11)]),
         10,
      );
      expect(large?.code).toBe("load-contract-large");
      expect(large?.detail).toEqual({ columns: 11, tables: 1 });
   });
});

describe("load-table-unreadable's wording", () => {
   it("does not say the database refused the read, which is load-check-incomplete since 0.25.1", () => {
      const finding = extractUnavailableFinding(
         "EXTRACT_REFUSED",
         "duckdb.orders",
         undefined,
         { environment: "e", package: "p" },
         new Date(),
      );
      expect(finding.code).toBe("load-table-unreadable");
      expect(finding.message).toContain("could not be checked");
      expect(finding.why).not.toContain("refused to read");
      expect(finding.why).toContain("load-check-incomplete");
   });
});
