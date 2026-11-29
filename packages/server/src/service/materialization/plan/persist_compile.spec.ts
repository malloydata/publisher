// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Characterization of the persist companion's compile
 * (`companionTargets`): each persist-leg source of a declaring file comes
 * back with its `BuildTarget`, or is left out with a reason, and a source
 * over a persisted upstream keeps the address of its first compile. Pins
 * today's targets and omission reasons, so a change to how the persist leg
 * computes its build reads shows here.
 */

import {
   InMemoryURLReader,
   type Model,
   type ModelDef,
   Runtime,
} from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import { persistSourceOf } from "../../governance/ir/compiled_model";
import { keyedOverlay } from "../../overlay_key";
import { materializationFixture } from "../../../test_helpers/materialization_fixture";
import { testFileURL } from "../../../test_helpers/test_file_url";
import { GeneratedFiles } from "../text/generated_files";
import { tableOwnerOf } from "./declaration";
import { companionTargets, type PersistLegSource } from "./persist_compile";
import { nearestPersistUpstreams, selectPersistSources } from "./persist_plan";

const fx = materializationFixture();
const ROOT = testFileURL("pkg/");
const FLAG = "##! experimental { persistence }\n";
const RAW = `source: raw is duckdb.sql("""
  select * from (values ('a', 1.5), ('b', 2.5)) as t(cat, amt)
""")
`;

/** A compiler over `files` in memory, as the build plan hands the companion one. */
function filesOver(files: Record<string, string>): GeneratedFiles {
   return GeneratedFiles.over(async (overlay) => {
      const all = keyedOverlay(
         Object.entries(files).map(([f, t]) => [`${ROOT}${f}`, t] as const),
      );
      for (const [url, text] of overlay) all.set(url, text);
      return {
         runtime: new Runtime({
            urlReader: new InMemoryURLReader(all),
            connections: fx.connections,
         }),
         importBaseURL: new URL(ROOT),
      };
   });
}

/** The persist leg's sources of `entry`, as the build plan hands them over. */
function legSources(model: Model, href: string): PersistLegSource[] {
   const md = model._modelDef as ModelDef;
   const contents = md.contents as unknown as Record<
      string,
      Record<string, unknown>
   >;
   const owns = (id: string) => {
      for (const def of Object.values(contents)) {
         if (def.sourceID !== id || def.type === "query") continue;
         const o = tableOwnerOf(def, contents);
         return o === "persist" || o === "materialize" ? o : undefined;
      }
      return undefined;
   };
   return selectPersistSources(
      contents,
      (url) => url === href,
      "m.malloy",
   ).selected.map((s) => ({
      ...s,
      author: persistSourceOf(model, s.sourceID)!,
      persistUpstreams: nearestPersistUpstreams(md, s.sourceID, owns),
   }));
}

async function targetsOf(
   files: Record<string, string>,
   compiler: GeneratedFiles = filesOver(files),
) {
   const entry = Object.keys(files)[0];
   const href = `${ROOT}${entry}`;
   const model = await fx.model(files, { root: ROOT });
   const sources = legSources(model, href);
   const upstreamDefs = new Map<string, Record<string, unknown>>();
   for (const s of sources) upstreamDefs.set(s.sourceID, s.def);
   const out = await companionTargets({
      files: compiler,
      href,
      modelDef: model._modelDef as { contents?: Record<string, unknown> },
      sources,
      upstreamDefs,
   });
   const name = (id: string) => id.slice(0, id.indexOf("@"));
   return {
      sources,
      built: Object.fromEntries([...out.built].map(([id, v]) => [name(id), v])),
      omitted: Object.fromEntries(
         [...out.omitted].map(([id, v]) => [name(id), v]),
      ),
   };
}

const CHAIN = {
   "m.malloy": `${FLAG}${RAW}
#@ persist name="pc_a"
source: a is raw -> { select: cat, amt }

#@ persist name="pc_b"
source: b is a -> { group_by: cat; aggregate: total is amt.sum() }

#@ persist name="pc_c"
source: c is raw -> { group_by: cat }
`,
};

describe("companionTargets", () => {
   it("gives every persist-leg source of the file a target, leaving none out", async () => {
      const { sources, built, omitted } = await targetsOf(CHAIN);
      expect(
         sources.map((s) => [s.sourceName, s.persistUpstreams.length]),
      ).toEqual([
         ["a", 0],
         ["b", 1],
         ["c", 0],
      ]);
      expect(omitted).toEqual({});
      expect(Object.keys(built).sort()).toEqual(["a", "b", "c"]);
      for (const v of Object.values(built)) expect("target" in v).toBe(true);
   });

   it("keeps a chained source's first-compile SQL: it reads its upstream's query, not its table", async () => {
      const { built } = await targetsOf(CHAIN);
      const sqlOf = (n: string) =>
         (built[n] as { target: { sql: string } }).target.sql;
      // The upstream's own SQL is inlined in the downstream's build SQL.
      expect(sqlOf("b")).not.toContain("pc_a");
      expect(sqlOf("a")).toContain("cat");
   });

   it("leaves every source out when the declaring file cannot be read", async () => {
      const { omitted, built } = await targetsOf(CHAIN, filesOver({}));
      expect(built).toEqual({});
      // The blanking reads the file first, so that is the reason given.
      expect(omitted).toEqual({
         a: "its files' #@ lines could not be blanked",
         b: "its files' #@ lines could not be blanked",
         c: "its files' #@ lines could not be blanked",
      });
   });
});
