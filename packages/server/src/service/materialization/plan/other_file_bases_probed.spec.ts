// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A stored base another model's downstream reaches before the base's own
 * model is collected is planned by `otherFileBases` with the same probe
 * the base's own collection uses, so the cached plan is the one the
 * package builds: a dimension that reads the query time zone is left out
 * of the table in both.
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
import { newCrossFileCompanions, otherFileBases } from "./materialize_compile";
import { installSettings } from "../../../test_helpers/settings_env";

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

const A = `##! experimental { persistence }
source: raw is duckdb.sql("SELECT 1 AS k, TIMESTAMP '2026-01-01 03:00:00' AS ts")
#(materialize) name="pb_a"
source: a is raw extend { dimension: hr is hour(ts) }
`;

describe("otherFileBases", () => {
   it("plans a base the way its own model's collection does, probed", async () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "other-file-probed-"));
      dirs.push(dir);
      fs.writeFileSync(path.join(dir, "a.malloy"), A);
      const duckdb = new DuckDBConnection("duckdb", ":memory:", dir);
      connections.push(duckdb);
      const conns = new FixedConnectionMap(
         new Map([["duckdb", duckdb]]),
         "duckdb",
      );
      const { restore } = installSettings({ env: {} });
      try {
         const base = pathToFileURL(dir + "/");
         const out = await otherFileBases(
            {
               packagePath: dir,
               modelPath: "m.malloy",
               crossFileCompanions: newCrossFileCompanions(),
               getRuntime: async (overlay) => ({
                  runtime: new Runtime({
                     urlReader: reader(overlay),
                     connections: conns,
                  }),
                  importBaseURL: base,
               }),
            },
            [path.join(dir, "a.malloy")],
         );
         const plan = out
            .get(path.join(dir, "a.malloy"))
            ?.plans.find((p) => p.sourceName === "a");
         expect(plan?.leftOut?.map((d) => d.dimension)).toEqual(["hr"]);
         expect(plan?.columns.map((c) => c.column)).not.toContain("hr");
      } finally {
         restore();
      }
   });
});
