// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The refusal provider (docs/inputs.md, §5): under enforce, a published
// version whose input fails its binding check refuses the sources that read
// it, whole, with everything that depends on them, and serves the rest. The
// refusal is checked after the gates and before any statement runs. It heals
// on the next passing check, with no republish.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { FixedConnectionMap, MalloyConfig } from "@malloydata/malloy";
import {
   afterAll,
   afterEach,
   beforeAll,
   describe,
   expect,
   it,
   spyOn,
} from "bun:test";
import * as path from "path";
import { AccessDeniedError, SourceRefusedError } from "../../errors";
import { unrecordedAudit } from "../governance/access_record";
import { packageFromFolder } from "../../test_helpers/package_from_folder";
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

source: orders is wh.table('orders') extend {
   measure: revenue is amount.sum()
}
source: customers is wh.table('customers')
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
const loaded: Package[] = [];
const wh = new DuckDBConnection("wh", path.join(temp.dir, "wh.duckdb"));
let contract: VersionContract;

const writeOrders = (withAmount: boolean) =>
   wh.runSQL(
      `CREATE OR REPLACE TABLE orders AS SELECT 1 AS id, 7 AS cid${withAmount ? ", 2.5::DOUBLE AS amount" : ""}`,
   );

function connections(): MalloyConfig {
   const config = new MalloyConfig({ connections: {} });
   config.wrapConnections(
      () => new FixedConnectionMap(new Map([["wh", wh]]), "wh"),
   );
   return config;
}

async function load(inputs?: PackageLoadInputs): Promise<Package> {
   const pkg = await packageFromFolder({
      environmentName: "env",
      packageName: "shop",
      packagePath: temp.dir,
      connections: connections(),
      versionId: "1.0.0",
      contract: inputs?.contract,
      ...(inputs?.check === "later" && { isUnchecked: true }),
   });
   loaded.push(pkg);
   return pkg;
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
   await writeOrders(true);
   await wh.runSQL("CREATE TABLE customers AS SELECT 7 AS id, 'ann' AS name");
   contract = (await load()).getInputContract()!;
});

afterEach(async () => {
   setInputCheckModeForTests(undefined);
   await writeOrders(true);
});

afterAll(async () => {
   for (const p of loaded) await p.releaseConnections();
   await wh.close();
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
         await wh.runSQL(
            change === "dropped"
               ? "DROP TABLE orders"
               : "ALTER TABLE orders RENAME TO orders_renamed",
         );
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
            await wh.runSQL("DROP TABLE IF EXISTS orders_renamed");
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
      const pkg = await load({ contract });
      const query = "run: orders -> { aggregate: n is count() }";
      expect(await run(pkg, query).catch((e: unknown) => e)).toBeInstanceOf(
         SourceRefusedError,
      );
      await writeOrders(true);
      await pkg.checkInputs();
      const row = pkg.inputsAnswer().inputs?.find((i) => i.handle === "orders");
      expect(row).toMatchObject({ verdict: "bound", reason: "healed" });
      const answer = await run(pkg, query);
      expect(JSON.stringify(answer)).toContain("1");
   });
});

describe("what a refused version reports", () => {
   it("keeps the finding that explains a refusal an unfinished check carried over", async () => {
      setInputCheckModeForTests("enforce");
      await writeOrders(false);
      const next = await load({ contract });
      const [explains] = next.getInputFindings();
      expect(explains.code).toBe("load-type-field-missing");
      // The next check gets no answer from the database.
      const away = ["fetchSchemaForTables", "runSQL"] as const;
      const spies = away.map((method) =>
         spyOn(wh, method).mockImplementation(async () => {
            throw new Error("connect ECONNREFUSED");
         }),
      );
      try {
         await next.checkInputs();
         expect(spies.some((spy) => spy.mock.calls.length > 0)).toBe(true);
      } finally {
         for (const spy of spies) spy.mockRestore();
      }
      expect(next.refusedInputCount()).toBe(1);
      const ids = next.getInputFindings().map((f) => f.id);
      // Once, beside what says that the check read nothing.
      expect(ids.filter((id) => id === explains.id)).toHaveLength(1);
      // `degraded` names a finding the version reports.
      for (const r of next.refusedSources()) {
         expect(ids).toContain(r.findingId);
      }
   });

   it("serves nothing when its only source is refused, beside a given", async () => {
      const lone = writeTempPackage(
         {
            "lone.malloy": `##! experimental.givens
given: REGION :: string
source: orders is wh.table('orders')
`,
         },
         { name: "lone" },
      );
      const loadLone = async (inputs?: PackageLoadInputs) => {
         const pkg = await packageFromFolder({
            environmentName: "env",
            packageName: "lone",
            packagePath: lone.dir,
            connections: connections(),
            versionId: "1.0.0",
            contract: inputs?.contract,
            ...(inputs?.check === "later" && { isUnchecked: true }),
         });
         loaded.push(pkg);
         return pkg;
      };
      try {
         await writeOrders(true);
         const captured = (await loadLone()).getInputContract()!;
         await writeOrders(false);
         setInputCheckModeForTests("enforce");
         const pkg = await loadLone({ contract: captured });
         expect(pkg.refusedInputCount()).toBe(1);
         expect(pkg.getInputFindings().map((f) => f.code)).toContain(
            "load-nothing-servable",
         );
         // One that was whole when it loaded says the same once a check
         // refuses its last source.
         await writeOrders(true);
         const whole = await loadLone({ contract: captured });
         expect(whole.refusedInputCount()).toBe(0);
         await writeOrders(false);
         await whole.checkInputs();
         const nothing = whole
            .getInputFindings()
            .find((f) => f.code === "load-nothing-servable");
         expect(nothing?.phase).toBe("query");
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
