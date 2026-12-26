// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The refusal provider (docs/inputs.md, §5): under enforce, a published
// version whose input fails its binding check refuses the sources that read
// it, whole, with everything that depends on them, and serves the rest. The
// refusal is checked after the gates and before any statement runs. It heals
// on the next passing check, with no republish.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { MalloyConfig } from "@malloydata/malloy";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "bun:test";
import * as path from "path";
import { AccessDeniedError, SourceRefusedError } from "../../errors";
import { unrecordedAudit } from "../governance/access_record";
import { packageFromFolder } from "../package/load_package";
import type { Package } from "../package/package";
import {
   usePackageLoadPool,
   writeTempPackage,
} from "../../test_helpers/temp_package";
import { setInputCheckModeForTests } from "./binding_check";
import type { PackageLoadInputs, VersionContract } from "./contract";
import { relationsReached, verdictsOf } from "./refusal";

usePackageLoadPool();

const temp = writeTempPackage(
   {
      "shop.malloy": `##! experimental.givens
#(secure)
given: ROLES :: string[]

source: orders is duckdb.table('data/orders.parquet') extend {
   measure: revenue is amount.sum()
}
source: customers is duckdb.table('data/customers.parquet')
source: big_orders is orders extend { where: amount > 1 }
source: customer_orders is customers extend {
   join_many: orders on orders.cid = id
}
#(authorize) 'admin' in $ROLES
source: gated is orders extend {}
query: order_count is orders -> { aggregate: n is count() }
`,
   },
   { name: "shop" },
);
const data = path.join(temp.dir, "data");
const loaded: Package[] = [];
let writer: DuckDBConnection;
let contract: VersionContract;

async function writeOrders(withAmount: boolean): Promise<void> {
   await writer.runSQL(
      `COPY (SELECT 1 AS id, 7 AS cid${withAmount ? ", 2.5::DOUBLE AS amount" : ""}) TO '${path.join(data, "orders.parquet")}' (FORMAT PARQUET)`,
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

/** Check `pkg`'s inputs as its environment does after a load or a bind. */
async function check(pkg: Package): Promise<void> {
   pkg.applyInputCheck(
      await pkg.readInputCheck(),
      new Date(),
      "load",
      "recheck",
   );
}

function run(pkg: Package, query: string, roles: string[] = ["admin"]) {
   return pkg.getModel("shop.malloy")!.runQuery(unrecordedAudit(), {
      query,
      filterParams: {},
      givens: { ROLES: roles },
      responseShape: "compact",
   });
}

beforeAll(async () => {
   writer = new DuckDBConnection("writer", ":memory:");
   await writer.runSQL(`SELECT 1`);
   const fs = await import("fs");
   fs.mkdirSync(data, { recursive: true });
   await writeOrders(true);
   await writer.runSQL(
      `COPY (SELECT 7 AS id, 'ann' AS name) TO '${path.join(data, "customers.parquet")}' (FORMAT PARQUET)`,
   );
   contract = (await load()).getInputContract()!;
});

afterEach(async () => {
   setInputCheckModeForTests(undefined);
   await writeOrders(true);
});

afterAll(async () => {
   for (const p of loaded) await p.releaseConnections();
   await writer.close();
   temp.cleanup();
});

describe("a source whose input fails its binding check, under enforce", () => {
   it("is refused whole, with every source and query that depends on it, and the rest serves", async () => {
      setInputCheckModeForTests("enforce");
      await writeOrders(false);
      const pkg = await load({ contract });
      // count() reads no column the drop removed: only whole-source refusal
      // refuses it.
      for (const query of [
         "run: orders -> { aggregate: n is count() }",
         "run: big_orders -> { aggregate: n is count() }",
         "run: customer_orders -> { group_by: name }",
         "run: order_count",
      ]) {
         const error = await run(pkg, query).catch((e: unknown) => e);
         expect(error).toBeInstanceOf(SourceRefusedError);
         const refused = error as SourceRefusedError;
         expect(refused.finding.code).toBe("load-type-field-missing");
         // The caller's form: no operator detail.
         expect(refused.finding.detail).toBeUndefined();
      }
      const served = await run(pkg, "run: customers -> { group_by: name }");
      expect(JSON.stringify(served)).toContain("ann");
      expect(
         pkg
            .refusedSources()
            .map((r) => r.sourceName)
            .sort(),
      ).toEqual([
         "big_orders",
         "customer_orders",
         "gated",
         "order_count",
         "orders",
      ]);
   });

   it.each(["dropped", "renamed"] as const)(
      "is refused when its table is %s, as DuckDB itself reports it",
      async (change) => {
         setInputCheckModeForTests("enforce");
         const file = path.join(data, "orders.parquet");
         const fs = await import("fs");
         if (change === "dropped") fs.rmSync(file);
         else fs.renameSync(file, path.join(data, "orders_renamed.parquet"));
         try {
            const pkg = await load({ contract });
            expect(pkg.refusedInputCount()).toBe(1);
            const error = await run(
               pkg,
               "run: orders -> { aggregate: n is count() }",
            ).catch((e: unknown) => e);
            expect(error).toBeInstanceOf(SourceRefusedError);
            expect((error as SourceRefusedError).finding.code).toBe(
               "load-table-missing",
            );
         } finally {
            fs.rmSync(path.join(data, "orders_renamed.parquet"), {
               force: true,
            });
         }
      },
   );

   it("answers a caller its gate denies with the gate's 403, never the refusal", async () => {
      setInputCheckModeForTests("enforce");
      await writeOrders(false);
      const pkg = await load({ contract });
      const denied = await run(
         pkg,
         "run: gated -> { aggregate: n is count() }",
         ["viewer"],
      ).catch((e: unknown) => e);
      expect(denied).toBeInstanceOf(AccessDeniedError);
      const admitted = await run(
         pkg,
         "run: gated -> { aggregate: n is count() }",
      ).catch((e: unknown) => e);
      expect(admitted).toBeInstanceOf(SourceRefusedError);
   });

   it("heals on the next passing check, with no republish", async () => {
      setInputCheckModeForTests("enforce");
      await writeOrders(false);
      const refused = await load({ contract });
      await writeOrders(true);
      const healed = await load({
         contract,
         previousVerdicts: refused.getInputVerdicts(),
      });
      const verdict = [...(healed.getInputVerdicts()?.values() ?? [])].find(
         (v) => v.handle === "'data/orders.parquet'",
      );
      expect(verdict).toMatchObject({ verdict: "bound", reason: "healed" });
      const answer = await run(
         healed,
         "run: orders -> { aggregate: n is count() }",
      );
      expect(JSON.stringify(answer)).toContain("1");
   });
});

describe('a query the warehouse rejects (docs/inputs.md, §4, "At query time")', () => {
   /** `pkg`'s re-check count as a query runs into a dropped column. */
   async function rechecksOf(pkg: Package): Promise<number> {
      let rechecks = 0;
      pkg.setInputRecheck(() => rechecks++);
      await writeOrders(false);
      // revenue reads the dropped column: the warehouse's binder rejects it.
      const error = await run(
         pkg,
         "run: orders -> { aggregate: revenue }",
      ).catch((e: unknown) => e);
      expect(error).toBeInstanceOf(Error);
      return rechecks;
   }

   it("re-checks a version loaded against its contract, though the error is mapped to a 400", async () => {
      setInputCheckModeForTests("enforce");
      expect(await rechecksOf(await load({ contract }))).toBe(1);
   });

   it("re-checks a version whose load just captured its contract, which holds no verdicts yet", async () => {
      setInputCheckModeForTests("enforce");
      const captured = await load();
      expect(captured.capturedInputContract()).toBe(true);
      expect(captured.getInputVerdicts()).toBeUndefined();
      expect(await rechecksOf(captured)).toBe(1);
   });

   it("re-checks nothing for a typo in an ad-hoc query", async () => {
      setInputCheckModeForTests("enforce");
      const pkg = await load({ contract });
      let rechecks = 0;
      pkg.setInputRecheck(() => rechecks++);
      // A field that does not exist, and a raw SQL call a caller's query may
      // not make: both answered before any statement runs.
      for (const query of [
         "run: orders -> { aggregate: x is sum(amout) }",
         "run: orders -> { aggregate: x is sum(nope_fn!number(amount)) }",
      ]) {
         const error = await run(pkg, query).catch((e: unknown) => e);
         expect(error).toBeInstanceOf(Error);
      }
      expect(rechecks).toBe(0);
   });

   it("re-checks nothing in observe mode", async () => {
      setInputCheckModeForTests("observe");
      expect(await rechecksOf(await load())).toBe(0);
   });
});

describe("what a refused version reports", () => {
   it("keeps the finding that explains a refusal an unfinished check carried over", async () => {
      setInputCheckModeForTests("enforce");
      await writeOrders(false);
      const next = await load({ contract });
      const carried = [...next.getInputVerdicts()!.values()].find(
         (v) => v.verdict === "refused",
      )!;
      const explains = carried.findings[0];
      // The next check could not finish for that input.
      const { id: _id, detectedAt: _at, phase: _phase, ...draft } = explains;
      const unfinished = await next.readInputCheck();
      next.applyInputCheck(
         {
            ...unfinished,
            inputs: {
               findings: [
                  { ...draft, code: "load-check-incomplete", severity: "warn" },
               ],
               checked: unfinished.inputs!.checked,
            },
         },
         new Date(),
         "load",
         "recheck",
      );
      expect(next.refusedInputCount()).toBe(1);
      const ids = next.getInputFindings().map((f) => f.id);
      expect(ids).toContain(explains.id);
      // Each finding once.
      expect(new Set(ids).size).toBe(ids.length);
      // `degraded` names a finding the version reports.
      for (const r of next.refusedSources()) {
         expect(ids).toContain(r.findingId);
      }
   });

   it("checks its inputs again on a manifest bind, compiled against its contract", async () => {
      setInputCheckModeForTests("enforce");
      const pkg = await load({ contract });
      expect(pkg.refusedInputCount()).toBe(0);
      await writeOrders(false);
      await pkg.reloadAllModels({});
      await check(pkg);
      // Compiled from the contract, not the live table: the file still
      // compiles, and the drifted input is refused.
      expect(pkg.refusedInputCount()).toBe(1);
      const error = await run(
         pkg,
         "run: orders -> { aggregate: n is count() }",
      ).catch((e: unknown) => e);
      expect(error).toBeInstanceOf(SourceRefusedError);
      const served = await run(pkg, "run: customers -> { group_by: name }");
      expect(JSON.stringify(served)).toContain("ann");
   });

   it("checks its inputs on a manifest bind of the copy that captured its contract", async () => {
      setInputCheckModeForTests("enforce");
      const captured = await load();
      expect(captured.capturedInputContract()).toBe(true);
      await writeOrders(false);
      await captured.reloadAllModels({});
      await check(captured);
      expect(captured.refusedInputCount()).toBe(1);
      const error = await run(
         captured,
         "run: orders -> { aggregate: n is count() }",
      ).catch((e: unknown) => e);
      expect(error).toBeInstanceOf(SourceRefusedError);
      const served = await run(
         captured,
         "run: customers -> { group_by: name }",
      );
      expect(JSON.stringify(served)).toContain("ann");
      // Its inputs report the bind's findings.
      const row = captured
         .inputsAnswer()
         .inputs?.find((i) => i.handle === "'data/orders.parquet'");
      expect(row?.findings?.map((f) => f.code)).toContain(
         "load-type-field-missing",
      );
   });

   it("serves nothing when its only source is refused, beside a given", async () => {
      const lone = writeTempPackage(
         {
            "lone.malloy": `##! experimental.givens
given: REGION :: string
source: orders is duckdb.table('data/orders.parquet')
`,
         },
         { name: "lone" },
      );
      const fs = await import("fs");
      fs.mkdirSync(path.join(lone.dir, "data"), { recursive: true });
      const file = path.join(lone.dir, "data", "orders.parquet");
      const loadLone = async (inputs?: PackageLoadInputs) => {
         const pkg = await packageFromFolder({
            environmentName: "env",
            packageName: "lone",
            packagePath: lone.dir,
            connections: new MalloyConfig({ connections: {} }),
            versionId: "1.0.0",
            ...(inputs ? { inputs } : {}),
         });
         loaded.push(pkg);
         return pkg;
      };
      try {
         await writer.runSQL(
            `COPY (SELECT 1 AS id, 2.5::DOUBLE AS amount) TO '${file}' (FORMAT PARQUET)`,
         );
         const captured = (await loadLone()).getInputContract()!;
         await writer.runSQL(
            `COPY (SELECT 1 AS id) TO '${file}' (FORMAT PARQUET)`,
         );
         setInputCheckModeForTests("enforce");
         const pkg = await loadLone({ contract: captured });
         expect(pkg.refusedInputCount()).toBe(1);
         expect(pkg.getInputFindings().map((f) => f.code)).toContain(
            "load-nothing-servable",
         );
         // A copy a query's re-check made, bound again by a manifest whose
         // check refuses its last source: the loss is the bind's, a load's.
         await writer.runSQL(
            `COPY (SELECT 1 AS id, 2.5::DOUBLE AS amount) TO '${file}' (FORMAT PARQUET)`,
         );
         const requeried = await loadLone({
            contract: captured,
            phase: "query",
         });
         expect(requeried.refusedInputCount()).toBe(0);
         await writer.runSQL(
            `COPY (SELECT 1 AS id) TO '${file}' (FORMAT PARQUET)`,
         );
         await requeried.reloadAllModels({});
         await check(requeried);
         const nothing = requeried
            .getInputFindings()
            .find((f) => f.code === "load-nothing-servable");
         expect(nothing?.phase).toBe("load");
      } finally {
         lone.cleanup();
      }
   });
});

describe("observe mode", () => {
   it("reports the drift and refuses nothing: the version compiles from its contract", async () => {
      setInputCheckModeForTests("observe");
      await writeOrders(false);
      const pkg = await load({ contract });
      expect(pkg.getInputFindings().map((f) => f.code)).toContain(
         "load-type-field-missing",
      );
      expect(pkg.refusedInputCount()).toBe(0);
      expect(pkg.refusedSources()).toEqual([]);
      // Reading the dropped column fails as the database fails it, never as
      // a refusal.
      const outcome = await run(
         pkg,
         "run: orders -> { aggregate: x is sum(amount) }",
      ).catch((e: unknown) => e);
      expect(outcome).toBeInstanceOf(Error);
      expect(outcome).not.toBeInstanceOf(SourceRefusedError);
   });
});

describe("the verdict rules", () => {
   const input = {
      connectionName: "duckdb",
      handle: "orders",
      kind: "table" as const,
      origin: "inferred" as const,
      columns: [],
   };
   const one = { formatVersion: 1 as const, capturedAt: "x", inputs: [input] };
   const finding = (code: string, severity: "error" | "warn") => ({
      id: "f",
      scope: "source" as const,
      cause: "origin" as const,
      code,
      severity,
      message: "m",
      why: "w",
      phase: "load" as const,
      detectedAt: "t",
      detail: { virtualName: "orders", connection: "duckdb" },
   });
   const at = new Date(0);

   it("keeps a refused handle refused, and a bound one bound, when its check did not finish", () => {
      const refused = verdictsOf(
         one,
         [finding("load-type-field-missing", "error")],
         undefined,
         at,
      );
      const after = verdictsOf(
         one,
         [finding("load-check-incomplete", "warn")],
         refused,
         at,
      );
      expect([...after.values()][0].verdict).toBe("refused");
      const bound = verdictsOf(one, [], undefined, at);
      const stays = verdictsOf(
         one,
         [finding("load-check-incomplete", "warn")],
         bound,
         at,
      );
      expect([...stays.values()][0].verdict).toBe("bound");
   });

   it("keeps the verdict of a handle the check did not read, refused or bound", () => {
      const refused = verdictsOf(
         one,
         [finding("load-type-field-missing", "error")],
         undefined,
         at,
      );
      // The next check read no input (only a kept file reads it): unknown.
      const unread = verdictsOf(one, [], refused, at, new Set());
      expect([...unread.values()][0].verdict).toBe("refused");
      // Read and passing, it heals.
      const read = verdictsOf(one, [], refused, at, new Set(refused.keys()));
      expect([...read.values()][0]).toMatchObject({
         verdict: "bound",
         reason: "healed",
      });
   });

   it("refuses nothing on a warning", () => {
      const v = verdictsOf(
         one,
         [finding("load-type-field-widened", "warn")],
         undefined,
         at,
      );
      expect([...v.values()][0].verdict).toBe("bound");
   });

   it("reaches every relation a source joins, at any depth, and the source a query names", () => {
      const table = (p: string) => ({
         type: "table",
         connection: "c",
         tablePath: p,
         fields: [] as unknown[],
      });
      const inner = table("c3");
      const mid = { ...table("c2"), join: "one", fields: [inner] };
      const root = { ...table("c1"), fields: [mid] };
      expect([...relationsReached(root, undefined)].sort()).toEqual(
         ['["c","c1"]', '["c","c2"]', '["c","c3"]'].sort(),
      );
      expect([
         ...relationsReached({ structRef: "s", pipeline: [] }, { s: root }),
      ]).toContain('["c","c3"]');
   });
});
