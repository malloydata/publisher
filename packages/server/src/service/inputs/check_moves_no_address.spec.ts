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
import { Package } from "../package";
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

async function load(inputs?: PackageLoadInputs): Promise<Package> {
   const pkg = await Package.create(
      "env",
      "shop",
      dir,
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

function addresses(pkg: Package): unknown {
   return JSON.stringify(pkg.getBuildPlan());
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
      await load({ contract });
      // ...and the next one still plans from the reading it had.
      const third = await load({ contract });
      expect(addresses(third)).toEqual(addresses(first));
   });
});
