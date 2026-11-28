// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The `#@ persist` companion's text: one aliased import of each persisted
 * source from its declaring file, and one build source per source under the
 * author's own line. Compiled over the author's file with its source-level
 * `#@` lines blanked, each build source's target is the author's source's
 * target, byte for byte, and nothing an extension inherits is planned.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   FixedConnectionMap,
   Runtime,
   type BuildTarget,
   type URLReader,
} from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { pathToFileURL } from "url";
import { overlayKey } from "../../overlay_key";
import { testFileURL } from "../../../test_helpers/test_file_url";
import { persistBlankedFiles } from "./persist_blanking";
import {
   generatePersistCompanionFile,
   persistBaseAlias,
   persistBuildSourceName,
   persistCompanionHref,
} from "./read_text";

describe("generatePersistCompanionFile", () => {
   it("is undefined with nothing to persist", () => {
      expect(generatePersistCompanionFile([], "m.malloy")).toBeUndefined();
   });

   it("imports each source under an alias and declares its build source under the author's line", () => {
      expect(
         generatePersistCompanionFile(
            [
               { sourceName: "b", persistLines: ['#@ persist name="b_t"'] },
               {
                  sourceName: "a",
                  persistLines: ['#@ persist storage="lake"'],
               },
            ],
            "m.malloy",
         ),
      ).toBe(
         `##! experimental.persistence
import { a__persist_base is a, b__persist_base is b } from "m.malloy"

#@ persist storage="lake"
source: a__persist is a__persist_base

#@ persist name="b_t"
source: b__persist is b__persist_base
`,
      );
   });

   it("quotes a name Malloy does not read bare, and the import path", () => {
      const text = generatePersistCompanionFile(
         [{ sourceName: "my source", persistLines: ["#@ persist"] }],
         'dir/we"ird.malloy',
      );
      expect(text).toContain(
         'import { `my source__persist_base` is `my source` } from "dir/we\\"ird.malloy"',
      );
      expect(text).toContain(
         "source: `my source__persist` is `my source__persist_base`",
      );
   });

   it("adds the author's other experiments to the flag line, plain words only", () => {
      const text = generatePersistCompanionFile(
         [{ sourceName: "s", persistLines: ["#@ persist"] }],
         "m.malloy",
         ["parameters", "persistence", "parameters", "bad flag"],
      );
      expect(text?.split("\n")[0]).toBe(
         "##! experimental { persistence parameters }",
      );
   });

   it("names its URL, aliases and build sources from the author's", () => {
      const declaring = testFileURL("pkg", "m.malloy");
      expect(persistCompanionHref(declaring)).toBe(
         `${declaring}.persist.malloy`,
      );
      expect(persistBaseAlias("s")).toBe("s__persist_base");
      expect(persistBuildSourceName("s")).toBe("s__persist");
   });
});

describe("the persist companion, compiled over the blanked author file", () => {
   const dirs: string[] = [];
   const connections: DuckDBConnection[] = [];
   afterAll(async () => {
      for (const c of connections) await c.close().catch(() => {});
      for (const d of dirs) fs.rmSync(d, { recursive: true, force: true });
   });

   async function targetsOf(
      text: string,
      persisted: { sourceName: string; persistLines: string[] }[],
   ): Promise<{
      author: Map<string, BuildTarget>;
      companion: Map<string, BuildTarget>;
   }> {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "persist-companion-"));
      dirs.push(dir);
      fs.writeFileSync(path.join(dir, "t.csv"), "a,b\n1,x\n2,y\n");
      fs.writeFileSync(path.join(dir, "m.malloy"), text);
      const duckdb = new DuckDBConnection("duckdb", ":memory:", dir);
      connections.push(duckdb);
      const conns = new FixedConnectionMap(
         new Map([["duckdb", duckdb]]),
         "duckdb",
      );
      const runtimeOver = (overlay: ReadonlyMap<string, string>) => {
         const urlReader: URLReader = {
            readURL: async (url: URL) =>
               overlay.get(overlayKey(url.href)) ??
               fs.readFileSync(url, "utf8"),
         };
         return new Runtime({ urlReader, connections: conns });
      };
      const byName = (
         targets: Awaited<ReturnType<Runtime["getBuildTargets"]>>,
      ) => {
         const out = new Map<string, BuildTarget>();
         for (const c of targets.connections) {
            for (const t of c.targets) {
               for (const s of t.sources) out.set(s.name, t);
            }
         }
         return out;
      };
      const url = pathToFileURL(path.join(dir, "m.malloy"));
      const authorRuntime = runtimeOver(new Map());
      const authorModel = await authorRuntime.getModel(url);
      const author = byName(await authorRuntime.getBuildTargets(authorModel));
      const blanked = await persistBlankedFiles(
         (authorModel as unknown as { _modelDef: unknown })._modelDef,
         (u) => fs.readFileSync(new URL(u), "utf8"),
      );
      expect(blanked).toBeDefined();
      const companionURL = new URL(persistCompanionHref(url.href));
      const overlay = new Map(blanked);
      overlay.set(
         overlayKey(companionURL.href),
         generatePersistCompanionFile(persisted, "m.malloy") as string,
      );
      const companionRuntime = runtimeOver(overlay);
      const companion = byName(
         await companionRuntime.getBuildTargets(
            await companionRuntime.getModel(companionURL),
         ),
      );
      return { author, companion };
   }

   const FLAG = "##! experimental.persistence\n";
   const T = "source: t is duckdb.table('t.csv')\n";

   it("gives a query source, a .sql() source and an own-persist extension their author targets, byte for byte", async () => {
      const text =
         `${FLAG}${T}` +
         `#@ persist name="q_t"\nsource: q is t -> { group_by: a, b }\n` +
         `#@ persist name="s_t"\nsource: s is duckdb.sql("""SELECT 1 AS a""")\n` +
         `#@ persist name="e_t"\nsource: e is t -> { group_by: a } extend { dimension: c is a + 1 }\n`;
      const persisted = ["e", "q", "s"].map((n) => ({
         sourceName: n,
         persistLines: [`#@ persist name="${n}_t"`],
      }));
      const { author, companion } = await targetsOf(text, persisted);
      for (const n of ["e", "q", "s"]) {
         const a = author.get(n);
         const c = companion.get(persistBuildSourceName(n));
         expect(c, n).toBeDefined();
         expect(c?.sql, n).toBe(a?.sql as string);
         expect(c?.buildId, n).toBe(a?.buildId as string);
      }
   });

   it("plans nothing an extension only inherits", async () => {
      const text =
         `${FLAG}${T}` +
         `#@ persist name="q_t"\nsource: q is t -> { group_by: a, b }\n` +
         `source: q2 is q extend { where: a > 0 }\n`;
      const { author, companion } = await targetsOf(text, [
         { sourceName: "q", persistLines: ['#@ persist name="q_t"'] },
      ]);
      // Malloy's own walk plans the extension at its base's address.
      expect([...author.keys()].sort()).toEqual(["q", "q2"]);
      expect([...companion.keys()]).toEqual([persistBuildSourceName("q")]);
   });
});
