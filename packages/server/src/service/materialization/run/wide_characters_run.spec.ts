// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Every kind of stored table is built and read with an emoji in the file that
 * declares it, and answers as live does. Malloy's columns count an emoji as
 * one character (service/core/text_span.ts). Known limit: Malloy gives no end
 * for a declaration with more emojis above it than it has characters, so a
 * source there is still answered live, or refused when it is declared `refuse`
 * (refuse_extensions_run.spec.ts).
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import type { DuckDBConnection } from "../../../storage/duckdb/DuckDBConnection";
import type { ResourceRepository } from "../../../storage/DatabaseInterface";
import {
   runToSettled,
   serviceOverEnvironment,
} from "../../../test_helpers/materialization_service_harness";
import { installSettings } from "../../../test_helpers/settings_env";
import {
   usePackageLoadPool,
   writePackageFiles,
} from "../../../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../../test_helpers/temp_storage";
import { parsePackageName } from "../../core/identity";
import { Environment } from "../../environment/environment";
import { unrecordedAudit } from "../../governance/access_record";
import { withModel } from "../../package/load_package";
import { runStoreBindingResolverFor } from "./run_history";

const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pa";
const EMOJI = "\u{1F4C8}";

const WAREHOUSE = {
   name: "warehouse",
   type: "duckdb",
   duckdbConnection: {
      setupSQL:
         "CREATE TABLE IF NOT EXISTS ev AS SELECT * FROM (VALUES (1, 'a', 1), (2, 'a', 2), (3, 'b', 4)) AS t(id, k, amount)",
   },
} as const;

/** The stored tables, `head` above them all and `inline` on each one's line. */
const files = (head: string, inline: string) => ({
   "m.malloy": `##! experimental { access_modifiers }
${head}
source: raw is warehouse.table('ev') extend { primary_key: id; measure: total is amount.sum() }
#(materialize)
${inline} source: plain is raw extend { dimension: twice is amount * 2 }
#(materialize)
${inline} source: by_k is raw -> {
  group_by: k ${inline}
  aggregate: total
} extend { measure: t is total.sum() }
#(materialize)
source: over_stored is by_k -> { group_by: k; aggregate: t }
#(materialize)
source: hidden is raw extend { private dimension: half is amount / 2 ${inline} measure: halves is half.sum() }
${inline} source: viewed is raw extend {
  #(materialize)
  ${inline} view: v is { group_by: k; aggregate: total }
}
source: rolled is warehouse.table('ev') extend {
  #(rollup) grain=["k"]
  ${inline} measure: total is amount.sum()
}
#(materialize)
${inline} query: named is raw -> { group_by: k; aggregate: total }
`,
   "imp.malloy": `${head}
import "m.malloy"
${inline} source: far is by_k extend { dimension: up is upper(k) ${inline} }
#(materialize)
${inline} source: far_stored is by_k -> { group_by: k; aggregate: t }
`,
});

/** Each kind's query, by its file. */
const QUERIES: Record<string, [file: string, query: string]> = {
   "a source": ["m", "plain -> { group_by: k; aggregate: total }"],
   "a query source": ["m", "by_k -> { group_by: k; aggregate: t }"],
   "a stored source over it": ["m", "over_stored -> { group_by: k, t }"],
   "a source with a private field": ["m", "hidden -> { aggregate: halves }"],
   "a view": ["m", "viewed -> v"],
   "a rollup": ["m", "rolled -> { group_by: k; aggregate: total }"],
   "a named query": ["m", "named"],
   "an extension in another file": [
      "imp",
      "far -> { group_by: up; aggregate: t }",
   ],
   "a stored source over another file's": [
      "imp",
      "far_stored -> { group_by: k, t }",
   ],
};

usePackageLoadPool();

describe("a stored table and an emoji", () => {
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let root: string;
   let env: Environment;
   let restoreSettings: () => void;

   beforeEach(() => {
      restoreSettings = installSettings({
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      }).restore;
   });
   afterEach(async () => {
      await env?.closeAllConnections();
      await disposeTempStorage({ db, root });
      restoreSettings();
   });

   /** What answers each kind, with its rows. */
   async function answers(): Promise<Record<string, [string, unknown]>> {
      const out: Record<string, [string, unknown]> = {};
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      for (const [kind, [file, query]] of Object.entries(QUERIES)) {
         const served = await withModel(pkg, `${file}.malloy`, (model) =>
            model!.runQuery(unrecordedAudit(), { query: `run: ${query}` }),
         );
         out[kind] = [served.servedFrom ?? "live", served.compactResult];
      }
      return out;
   }

   async function loadAndBuild(head: string, inline: string) {
      let envPath: string;
      ({ root, envPath, db, repo } = await openTempStorage("wide-run-", {
         id: ENV_ID,
         name: ENV,
      }));
      writePackageFiles(`${envPath}/${PKG}`, files(head, inline), {
         manifest: { name: PKG, description: "fixture" },
      });
      env = await Environment.create(ENV, envPath, [WAREHOUSE as never]);
      env.setRunStoreBindingResolver(runStoreBindingResolverFor(repo, ENV_ID));
      await env.addPackage(PKG);
      const live = await answers();
      const run = await runToSettled(
         serviceOverEnvironment(
            () => repo,
            () => env,
         ),
         repo,
         ENV,
         PKG,
      );
      expect(run.status).toBe("MANIFEST_FILE_READY");
      return { live, built: await answers() };
   }

   for (const [label, head, inline] of [
      ["no emoji", "// x", ""],
      ["one above it", `// ${EMOJI}`, ""],
      ["several above it", `// ${EMOJI.repeat(9)}`, ""],
      ["one on its line", "", `/* ${EMOJI} */`],
      ["one above it and one on its line", `// ${EMOJI}`, `/* ${EMOJI} */`],
   ]) {
      it(`is built and read with ${label}`, async () => {
         const { live, built } = await loadAndBuild(head, inline);
         expect(built).toEqual(
            Object.fromEntries(
               Object.entries(live).map(([kind, [, rows]]) => [
                  kind,
                  ["database", rows],
               ]),
            ),
         );
      }, 120_000);
   }

   it("answers a source live, and rightly, below more emojis than it has characters", async () => {
      const { live, built } = await loadAndBuild(`// ${EMOJI.repeat(300)}`, "");
      expect(built["a source"]).toEqual(live["a source"]);
      for (const [kind, [, rows]] of Object.entries(built)) {
         expect([kind, rows]).toEqual([kind, live[kind][1]]);
      }
   }, 120_000);
});
