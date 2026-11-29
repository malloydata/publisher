// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The persist leg on shapes Malloy core's walk planned and the leg must plan
 * the same way: a package whose path holds `@`, a source name holding a
 * newline or `@`, parameter defaults of every kind Malloy accepts, and a
 * file that already declares the name the leg's build source would take.
 * Each is planned as a package load plans it, and pinned to the source v1
 * planned at the address a parameterless control gets.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   Runtime,
   type URLReader,
} from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { pathToFileURL } from "url";
import { installSettings } from "../../../test_helpers/settings_env";
import { splitSourceID } from "../domain/table_plans";
import {
   collectModelBuildPlan,
   derivePackagePlan,
   emptyBuildPlanParts,
   finishBuildPlan,
} from "./build_plan";
import { runLoadGateText } from "./build_plan_compile";

const dirs: string[] = [];
const connections: DuckDBConnection[] = [];
afterAll(async () => {
   for (const c of connections) await c.close().catch(() => {});
   for (const d of dirs) fs.rmSync(d, { recursive: true, force: true });
});

function reader(overlay: ReadonlyMap<string, string>): URLReader {
   return {
      readURL: async (url: URL) =>
         overlay.get(url.href) ?? fs.readFileSync(url, "utf8"),
   };
}

interface Planned {
   /** `name=address` of each planned source, sorted. */
   planned: string[];
   /** `name: reason` of each omission. */
   omitted: string[];
   /** `name: reason` of each refusal. */
   refused: string[];
   gate: string;
}

/**
 * Plan `text` as `m.malloy`, in a package directory at `prefix` under a fresh
 * temp root, as a package load plans it.
 */
async function plan(text: string, prefix = "p"): Promise<Planned> {
   const root = fs.mkdtempSync(path.join(os.tmpdir(), "persist-shapes-"));
   dirs.push(root);
   const dir = path.join(root, prefix);
   fs.mkdirSync(dir, { recursive: true });
   fs.writeFileSync(path.join(dir, "t.csv"), "a,b\n1,x\n2,y\n");
   fs.writeFileSync(path.join(dir, "m.malloy"), text);
   const duckdb = new DuckDBConnection("duckdb", ":memory:", dir);
   connections.push(duckdb);
   const conns = new FixedConnectionMap(
      new Map([["duckdb", duckdb]]),
      "duckdb",
   );
   const { restore } = installSettings({
      env: { PERSIST_STORAGE_MODE: "on" },
   });
   try {
      const base = pathToFileURL(dir + "/");
      const runtime = new Runtime({
         urlReader: reader(new Map()),
         connections: conns,
      });
      const parts = emptyBuildPlanParts();
      const materializer = runtime.loadModel(new URL("m.malloy", base), {
         importBaseURL: base,
      });
      await collectModelBuildPlan(parts, {
         modelPath: "m.malloy",
         packagePath: dir,
         materializer,
         malloyModel: await materializer.getModel(),
         runtime,
         getRuntime: async (overlay) => ({
            runtime: new Runtime({
               urlReader: reader(overlay),
               connections: conns,
            }),
            importBaseURL: base,
         }),
      });
      const packagePlan = derivePackagePlan(
         finishBuildPlan(parts, {
            connectionDigests: { duckdb: "digest" },
            connections: new Map(),
            versionScoped: false,
            keepIncrementalUnbuildable: true,
         }),
         null,
      );
      const wire = packagePlan.plan;
      const nameOf = (id: string) => splitSourceID(id)?.name ?? id;
      return {
         planned: Object.values(wire?.sources ?? {})
            .map((s) => `${s.name}=${s.sourceEntityId}`)
            .sort(),
         omitted: (wire?.omittedSources ?? [])
            .map((o) => `${nameOf(o.sourceID)}: ${o.reason}`)
            .sort(),
         refused: Object.values(wire?.refusedSources ?? {})
            .map((r) => `${r.name}: ${r.reason}`)
            .sort(),
         gate: runLoadGateText(packagePlan, {
            enforceCollisions: true,
            versionScoped: false,
         }),
      };
   } finally {
      restore();
   }
}

const FLAGS = "##! experimental { persistence parameters }\n";
const T = "source: t is duckdb.table('t.csv')\n";
const QUERY = "t -> { group_by: a }";

/** The address a parameterless `#@ persist` source over `QUERY` gets. */
async function controlAddress(): Promise<string> {
   const { planned } = await plan(
      `${FLAGS}${T}#@ persist\nsource: q is ${QUERY}\n`,
   );
   expect(planned).toHaveLength(1);
   return planned[0].split("=")[1];
}

describe("the persist leg plans what v1 planned", () => {
   it("in a package whose path holds @", async () => {
      const address = await controlAddress();
      const out = await plan(
         `${FLAGS}${T}#@ persist\nsource: q is ${QUERY}\n`,
         "@scope/pkg",
      );
      expect(out).toEqual({
         planned: [`q=${address}`],
         omitted: [],
         refused: [],
         gate: "",
      });
   });

   it("a source whose name holds a newline or an @", async () => {
      const out = await plan(
         `${FLAGS}${T}#@ persist\nsource: \`p\\nq\` is ${QUERY}\n#@ persist\nsource: \`a@b\` is t -> { group_by: b }\n`,
      );
      expect(out.planned.map((p) => p.split("=")[0])).toEqual(["a@b", "p\nq"]);
      expect(out.omitted).toEqual([]);
   });

   it("a parameter default of every kind Malloy accepts, at the address v1 gave it", async () => {
      const address = await controlAddress();
      for (const declared of [
         "p::timestamp is @2024-01-01 10:20:30[America/New_York]",
         "p::date is @2024-01",
         "p::date is @2024-Q1",
         "p::number is 1 + 1",
         "p::string is concat('a', 'b')",
         "p::timestamp is @2024-01-01 10:20:30",
         "p::date is @2024-01-01",
         "p::boolean is true",
         "p::string is 'o\\'b'",
      ]) {
         const out = await plan(
            `${FLAGS}${T}#@ persist\nsource: q(${declared}) is ${QUERY}\n`,
         );
         expect(out, declared).toEqual({
            planned: [`q=${address}`],
            omitted: [],
            refused: [],
            gate: "",
         });
      }
   });

   it("a file that already declares the build source's name: the build source takes the next free one", async () => {
      const address = await controlAddress();
      const out = await plan(
         `${FLAGS}${T}#@ persist\nsource: q is ${QUERY}\nsource: q__persist is t\nsource: q__persist_2 is t\n`,
      );
      expect(out).toEqual({
         planned: [`q=${address}`],
         omitted: [],
         refused: [],
         gate: "",
      });
   });
});
