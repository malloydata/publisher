// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The `#@ persist` companion's text: the declaring file itself, flagged on
 * line 1, with one build source per source appended in its scope under the
 * source's full `#@` chain, forwarding its parameters. Compiled over the
 * file's own URL with its source-level `#@` lines blanked, each build
 * source's target is the author's source's target byte for byte, an
 * unexported source is reached, and nothing an extension only inherits is
 * planned.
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
import { persistBlankedFiles } from "./persist_blanking";
import {
   appendedAt,
   authorLineOf,
   PERSIST_COMPANION_LINE_SHIFT,
   persistBuildSourceName,
   persistCompanionText,
} from "./persist_companion";

describe("persistCompanionText", () => {
   it("flags line 1, keeps the author's text below it, and appends each build source under its chain", () => {
      const out = persistCompanionText(
         "source: t is duckdb.sql('SELECT 1 AS a')\n",
         [
            {
               sourceName: "b",
               notes: ['#@ persist name="b_t"'],
            },
            {
               sourceName: "a",
               notes: ['#@ persist storage="lake"', '#@ name="a_t"'],
            },
         ],
         new Set(["t", "a", "b"]),
      );
      expect(out.text).toBe(
         `##! experimental.persistence
source: t is duckdb.sql('SELECT 1 AS a')

#@ persist storage="lake"
#@ name="a_t"
source: a__persist is a

#@ persist name="b_t"
source: b__persist is b
`,
      );
      expect(out.appended).toEqual([
         {
            sourceName: "a",
            buildSourceName: "a__persist",
            startLine: 3,
            endLine: 5,
         },
         {
            sourceName: "b",
            buildSourceName: "b__persist",
            startLine: 7,
            endLine: 8,
         },
      ]);
      expect(out.refused).toEqual([]);
      expect(appendedAt(out.appended, 4)?.sourceName).toBe("a");
      expect(appendedAt(out.appended, 1)).toBeUndefined();
   });

   it("always ends the author's text with a newline, so a trailing comment swallows nothing", () => {
      const out = persistCompanionText(
         "source: t is duckdb.sql('SELECT 1 AS a')\n// c",
         [{ sourceName: "t", notes: ["#@ persist"] }],
         new Set(["t"]),
      );
      expect(out.text.split("\n").slice(2, 5)).toEqual([
         "// c",
         "",
         "#@ persist",
      ]);
   });

   it("forwards every parameter, with its type and its default", () => {
      const out = persistCompanionText(
         "",
         [
            {
               sourceName: "q",
               notes: ["#@ persist"],
               parameters: [
                  { name: "p", type: "string" },
                  { name: "n", type: "number", default: 3 },
                  { name: "s", type: "string", default: "o'b" },
               ],
            },
         ],
         new Set(["q"]),
      );
      expect(out.text).toContain(
         "source: q__persist(p::string, n::number is 3, s::string is 'o\\'b') is q(p is p, n is n, s is s)",
      );
   });

   it("forwards a date or timestamp default as a time literal, and refuses one with a zone", () => {
      const out = persistCompanionText(
         "",
         [
            {
               sourceName: "q",
               notes: ["#@ persist"],
               parameters: [
                  { name: "d", type: "date", default: { time: "2024-01-01" } },
                  {
                     name: "t",
                     type: "timestamp",
                     default: { time: "2024-01-01 10:20:30" },
                  },
               ],
            },
            {
               sourceName: "z",
               notes: ["#@ persist"],
               parameters: [
                  {
                     name: "t",
                     type: "timestamp",
                     default: { time: "2024-01-01 10:20:30 UTC" },
                  },
               ],
            },
         ],
         new Set(["q", "z"]),
      );
      expect(out.text).toContain(
         "source: q__persist(d::date is @2024-01-01, t::timestamp is @2024-01-01 10:20:30) is q(d is d, t is t)",
      );
      expect(out.refused.map((r) => r.sourceName)).toEqual(["z"]);
   });

   it("refuses alone a source whose build name the file takes, whose chain holds a bad line, or whose default cannot be written", () => {
      const out = persistCompanionText(
         "",
         [
            // A compiled note's text ends with its line break.
            { sourceName: "ok", notes: ["#@ persist\n"] },
            { sourceName: "x", notes: ["#@ persist"] },
            { sourceName: "y", notes: ["#@ persist\n#@ name=z"] },
            { sourceName: "w", notes: ["# doc", "#@ persist"] },
            {
               sourceName: "v",
               notes: ["#@ persist"],
               parameters: [{ name: "p", type: "date", default: "2024" }],
            },
         ],
         new Set(["ok", "x", "x__persist", "y", "w", "v"]),
      );
      expect(out.appended.map((a) => a.sourceName)).toEqual(["ok"]);
      expect(out.refused.map((r) => r.sourceName).sort()).toEqual([
         "v",
         "w",
         "x",
         "y",
      ]);
   });

   it("names its build sources and maps a line back across the flag", () => {
      expect(persistBuildSourceName("s")).toBe("s__persist");
      expect(PERSIST_COMPANION_LINE_SHIFT).toBe(1);
      expect(authorLineOf(5)).toBe(4);
   });
});

describe("the companion, compiled over the declaring file's own URL", () => {
   const dirs: string[] = [];
   const connections: DuckDBConnection[] = [];
   afterAll(async () => {
      for (const c of connections) await c.close().catch(() => {});
      for (const d of dirs) fs.rmSync(d, { recursive: true, force: true });
   });

   /** Each target by the name of the source it plans, author and companion. */
   async function targetsOf(
      text: string,
      persisted: {
         sourceName: string;
         notes: string[];
         parameters?: { name: string; type: "number" }[];
      }[],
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
      const modelDef = (authorModel as unknown as { _modelDef: unknown })
         ._modelDef;
      const blanked = await persistBlankedFiles(modelDef, (u) =>
         fs.readFileSync(new URL(u), "utf8"),
      );
      expect(blanked).toBeDefined();
      const declared = new Set(
         Object.keys((modelDef as { contents: object }).contents),
      );
      const companionText = persistCompanionText(
         blanked?.get(overlayKey(url.href)) ?? text,
         persisted,
         declared,
      );
      expect(companionText.refused).toEqual([]);
      const overlay = new Map(blanked);
      overlay.set(overlayKey(url.href), companionText.text);
      const companionRuntime = runtimeOver(overlay);
      const companion = byName(
         await companionRuntime.getBuildTargets(
            await companionRuntime.getModel(url),
         ),
      );
      return { author, companion };
   }

   const FLAGS = "##! experimental { persistence parameters }\n";
   const T = "source: t is duckdb.table('t.csv')\n";

   it("gives a query source, a .sql() source and an own-persist extension their author targets, byte for byte", async () => {
      const text =
         `${FLAGS}${T}` +
         `#@ persist name="q_t"\nsource: q is t -> { group_by: a, b }\n` +
         `#@ persist name="s_t"\nsource: s is duckdb.sql("""SELECT 1 AS a""")\n` +
         `#@ persist name="e_t"\nsource: e is t -> { group_by: a } extend { dimension: c is a + 1 }\n`;
      const { author, companion } = await targetsOf(
         text,
         ["e", "q", "s"].map((n) => ({
            sourceName: n,
            notes: [`#@ persist name="${n}_t"`],
         })),
      );
      for (const n of ["e", "q", "s"]) {
         const a = author.get(n);
         const c = companion.get(persistBuildSourceName(n));
         expect(c, n).toBeDefined();
         expect(c?.sql, n).toBe(a?.sql as string);
         expect(c?.buildId, n).toBe(a?.buildId as string);
      }
      // Blanked: only the appended build sources persist.
      expect([...companion.keys()].sort()).toEqual([
         "e__persist",
         "q__persist",
         "s__persist",
      ]);
   });

   it("reaches a source the file does not export", async () => {
      const text =
         `${FLAGS}${T}` +
         `#@ persist name="q_t"\nsource: q is t -> { group_by: a }\n` +
         `#@ persist name="r_t"\nsource: r is t -> { group_by: b }\n` +
         `export { r }\n`;
      const { author, companion } = await targetsOf(text, [
         { sourceName: "q", notes: ['#@ persist name="q_t"'] },
         { sourceName: "r", notes: ['#@ persist name="r_t"'] },
      ]);
      expect(companion.get("q__persist")?.sql).toBe(
         author.get("q")?.sql as string,
      );
      expect(companion.get("r__persist")?.sql).toBe(
         author.get("r")?.sql as string,
      );
   });

   it("forwards a parameter the pipeline does not read, at the author's target", async () => {
      const text = `${FLAGS}${T}#@ persist name="p_t"\nsource: p(x::number) is t -> { group_by: a }\n`;
      const { author, companion } = await targetsOf(text, [
         {
            sourceName: "p",
            notes: ['#@ persist name="p_t"'],
            parameters: [{ name: "x", type: "number" }],
         },
      ]);
      expect(companion.get("p__persist")?.sql).toBe(
         author.get("p")?.sql as string,
      );
   });

   it("plans nothing an extension only inherits, and survives a last line with no newline", async () => {
      const text =
         `${FLAGS}${T}` +
         `#@ persist name="q_t"\nsource: q is t -> { group_by: a, b }\n` +
         `source: q2 is q extend { where: a > 0 }\n// end`;
      const { author, companion } = await targetsOf(text, [
         { sourceName: "q", notes: ['#@ persist name="q_t"'] },
      ]);
      // Malloy's own walk plans the extension at its base's address.
      expect([...author.keys()].sort()).toEqual(["q", "q2"]);
      expect([...companion.keys()]).toEqual(["q__persist"]);
   });
});
