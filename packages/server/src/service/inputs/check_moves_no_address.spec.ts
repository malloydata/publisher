// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The binding check's fresh reads are its own (docs/inputs.md, §4): a load
// of a version with a stored contract, after its warehouse changed, never
// moves a stored table's address, which main moves only on a reload or a
// publish. The reads go through one environment connection, shared by every
// load, as a server's are.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { FixedConnectionMap, MalloyConfig } from "@malloydata/malloy";
import {
   usePackageLoadPool,
   writePackageFiles,
} from "../../test_helpers/temp_package";
import { Package } from "../package/package";
import type { PackageLoadInputs } from "./contract";

usePackageLoadPool();

const MODEL = `##! experimental.persistence
#(materialize)
source: summary is lake.table('t') -> {
  group_by: k
  aggregate: n is count()
}
`;

let dir: string;
let lake: DuckDBConnection;
const loaded: Package[] = [];

async function load(
   inputs?: PackageLoadInputs,
   packageDir: string = dir,
): Promise<Package> {
   const pkg = await Package.create(
      "env",
      "shop",
      packageDir,
      environmentConfig(),
      false,
      { versionId: "1.0.0", ...(inputs ? { inputs } : {}) },
   );
   loaded.push(pkg);
   return pkg;
}

/** The environment's connections: `lake`, one object every load shares. */
function environmentConfig(): MalloyConfig {
   const config = new MalloyConfig({ connections: {} });
   const connections = new FixedConnectionMap(
      new Map([["lake", lake]]),
      "lake",
   );
   config.wrapConnections(() => connections);
   return config;
}

/** The build plan's stored sources: what an address is derived from. */
function addresses(pkg: Package): string {
   const sources = pkg.getBuildPlan()?.sources ?? {};
   // A concrete stored source, or the comparison would hold vacuously.
   expect(Object.values(sources).map((s) => s.name)).toEqual(["summary"]);
   return JSON.stringify(sources);
}

beforeAll(async () => {
   dir = fs.mkdtempSync(path.join(os.tmpdir(), "check-moves-no-address-"));
   writePackageFiles(
      dir,
      { "m.malloy": MODEL },
      { manifest: { name: "shop" } },
   );
   lake = new DuckDBConnection("lake", path.join(dir, "lake.duckdb"));
   await lake.runSQL("CREATE TABLE t AS SELECT 1::INTEGER AS k");
   await lake.runSQL("CREATE TABLE u AS SELECT 1::INTEGER AS k");
});

afterAll(async () => {
   for (const p of loaded) await p.releaseConnections();
   await lake.close();
   fs.rmSync(dir, { recursive: true, force: true });
});

describe("the binding check's reads", () => {
   it("never move a stored table's address on a later load", async () => {
      const first = await load();
      const contract = first.getInputContract()!;
      await lake.runSQL("ALTER TABLE t ALTER k TYPE BIGINT");
      // A load with the stored contract runs the check (a fresh read)...
      const second = await load({ contract });
      expect(
         second.getInputFindings().map((f) => [f.code, f.detail?.tableColumns]),
      ).toEqual([["load-type-field-widened", ["k"]]]);
      expect(addresses(second)).toEqual(addresses(first));
      // ...and the next one still plans from the reading it had.
      const third = await load({ contract });
      expect(addresses(third)).toEqual(addresses(first));
   });

   it("a capture that no plan reads leaves the table's last reading unset", async () => {
      // A version with no stored source captures its contract, reading u's
      // native types for this job only...
      const plain = path.join(dir, "plain");
      writePackageFiles(
         plain,
         { "m.malloy": "source: s is lake.table('u')\n" },
         { manifest: { name: "shop" } },
      );
      const captured = await load(undefined, plain);
      expect(captured.getInputContract()?.inputs[0]?.columns).toMatchObject([
         { name: "k", nativeType: "INTEGER" },
      ]);
      await lake.runSQL("ALTER TABLE u ALTER k TYPE BIGINT");
      // ...so a later plan over u reads its catalog, not that capture.
      const stored = path.join(dir, "stored");
      writePackageFiles(
         stored,
         {
            "m.malloy": `##! experimental.persistence
#(materialize)
source: s2 is lake.table('u') -> { group_by: k }
`,
         },
         { manifest: { name: "shop" } },
      );
      const planned = await load(undefined, stored);
      const source = Object.values(planned.getBuildPlan()?.sources ?? {})[0];
      expect(source?.upstreamSchemas).toMatchObject([
         { table: "u", columns: [{ name: "k", nativeType: "BIGINT" }] },
      ]);
   });
});
