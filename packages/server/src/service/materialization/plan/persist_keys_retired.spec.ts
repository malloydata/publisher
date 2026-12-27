// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `#@ persist` with a Publisher key on a view or a named query fails the load
 * (`persist-retired-key`) with the `#(materialize)` line that carries the
 * same keys; on a source it fails the load as `persist-retired`, with the
 * same rewrite. A bare `#@ persist` on a source, a view or a named query
 * fails the load as `persist-retired`; `#@ -persist` and the `#@ persist`
 * lines Publisher generates for its own builds are never reported.
 */

import { describe, expect, it } from "bun:test";
import fs from "fs/promises";
import os from "os";
import path from "path";
import { Environment } from "../../environment/environment";
import { writePackageFiles } from "../../../test_helpers/temp_package";
import { planPackages } from "../../../test_helpers/materialization_fixture";
import { derivePackagePlan } from "./build_plan";
import { Annotations } from "@malloydata/malloy";
import { parseAnnotation } from "@malloydata/malloy-tag";
import { annotationNearMisses } from "../../model/annotation_near_miss";
import { persistKeysRetiredFindings } from "../../core/annotations/annotation_reader";

import { loadVerdictOfPlan } from "../package_warnings";
import { testFileURL } from "../../../test_helpers/test_file_url";

const AT = {
   url: testFileURL("m.malloy"),
   range: { start: { line: 0, character: 0 }, end: { line: 0, character: 1 } },
};

const packages = planPackages({});
const compiled = async (text: string) =>
   (await packages.plan({ "m.malloy": text })).c;

const RAW = `##! experimental.persistence
source: raw is duckdb.sql("select 1 as id, 'a' as c")
`;

const retired = (c: Awaited<ReturnType<typeof compiled>>) =>
   (c.annotationFindings ?? [])
      .filter((f) => f.code === "persist-retired-key")
      .map((f) => [f.subject, f.outcome, f.rewrite ?? f.message]);

describe("#@ persist with a Publisher key", () => {
   it("names the line the source is read as: a base's name= is not carried to its extension", async () => {
      const c =
         await compiled(`${RAW}#@ persist name="base_t" freshness.window="1d"
source: base is raw -> { group_by: id, c }
#@ persist
source: child is base extend { where: id > 0 }
`);
      const rewrites = Object.fromEntries(
         (c.annotationFindings ?? [])
            .filter((f) => f.code === "persist-retired")
            .map((f) => [f.subject, f.rewrite?.split(" in place of")[0]]),
      );
      expect(rewrites).toEqual({
         base: 'write `#(materialize) name="base_t" freshness.window="1d"`',
         child: 'write `#(materialize) freshness.window="1d"`',
      });
   });

   it("fails the load on a source, with the #(materialize) line carrying every key", async () => {
      const c =
         await compiled(`${RAW}#@ persist name="x" freshness.window="1d" query_metadata.team="ops"
source: s is raw -> { group_by: id, c }
`);
      expect(retired(c)).toEqual([]);
      const refused = (c.annotationFindings ?? []).filter(
         (f) => f.code === "persist-retired",
      );
      expect(refused.map((f) => [f.subject, f.outcome])).toEqual([
         ["s", "malformed"],
      ]);
      expect(refused[0]?.rewrite).toBe(
         'write `#(materialize) name="x" freshness.window="1d" query_metadata.team="ops"` in place of the `#@ persist` line. A query-shaped source then rebuilds once: the same table name and answers, under a new entity id, and a source whose own `where:` reads no given stores only the rows it admits (docs/materialization-migration.md)',
      );
      const verdict = loadVerdictOfPlan(derivePackagePlan(c, null), {
         versionScoped: false,
      });
      expect(verdict.refusals).toEqual([
         expect.stringContaining("[persist-retired]"),
      ]);
      expect(verdict.warnings.map((w) => w.code)).not.toContain(
         "persist-retired",
      );
   });

   it("reports a key inside persist { … } once: an old key form on a source, persist-retired-key on a view or query", () => {
      const nested = '#@ persist { name="x" }';
      const oldForms = (placement: "source" | "view" | "query") =>
         annotationNearMisses([{ text: nested, placement }]).map((f) => f.code);
      expect(oldForms("source")).toEqual(["annotation-old-key-form"]);
      expect(oldForms("view")).toEqual([]);
      expect(oldForms("query")).toEqual([]);
      // On a source the old key form carries the keys: no keyed finding beside it.
      expect(
         persistKeysRetiredFindings(
            new Annotations({
               blockNotes: [{ text: nested, at: AT }],
            } as never),
            "source",
         ),
      ).toEqual([]);
      // On a view or a named query, persist-retired-key carries the rewrite.
      expect(
         persistKeysRetiredFindings(
            new Annotations({
               blockNotes: [{ text: nested, at: AT }],
            } as never),
            "view",
         ).map((f) => [f.code, f.rewrite]),
      ).toEqual([
         [
            "persist-retired-key",
            'write `#(materialize) name="x"` in place of the `#@ persist` line (`#@ -persist` stays valid)',
         ],
      ]);
   });

   it("fails on a view and a named query, a key inside persist { … } included", async () => {
      const c = await compiled(`${RAW}source: t is raw extend {
  #@ persist { name="v" }
  view: v is { group_by: c }
}
#@ persist refresh="full"
query: q is raw -> { group_by: c }
`);
      const got = retired(c);
      expect(got.map(([subject]) => subject).sort()).toEqual(["q", "t -> v"]);
      expect(got.every(([, outcome]) => outcome === "malformed")).toBe(true);
      expect(String(got.find(([s]) => s === "q")?.[2])).toContain(
         '`#(materialize) refresh="full"`',
      );
      expect(String(got.find(([s]) => s === "t -> v")?.[2])).toContain(
         '`#(materialize) name="v"`',
      );
   });

   it("reports the same codes for one line on a view and a named query, each malformed", async () => {
      const codesOf = async (line: string) => {
         const c = await compiled(`${RAW}source: t is raw extend {
  ${line}
  view: v is { group_by: c }
}
${line}
query: q is raw -> { group_by: c }
`);
         const of = (subject: string) =>
            (c.annotationFindings ?? [])
               .filter((f) => f.subject === subject)
               .map((f) => [f.code, f.outcome]);
         // `persist-view-invalid` and `persist-query-invalid` are one
         // finding, named for where it is.
         const kind = (rows: string[][]) =>
            rows.map(([code, outcome]) => [
               code.replace(/-(view|query)-/, "-<result>-"),
               outcome,
            ]);
         return { view: kind(of("t -> v")), query: kind(of("q")) };
      };
      for (const line of [
         '#@ persist partition="x" name="a b"',
         '#@ persist nmae="x"',
         '#@ persist partition="x"',
         "#@ persist name=@env.T",
      ]) {
         const { view, query } = await codesOf(line);
         expect([line, view.map(([code]) => code).sort()]).toEqual([
            line,
            query.map(([code]) => code).sort(),
         ]);
         expect(view.length).toBeGreaterThan(0);
         expect(
            [...view, ...query].every(([, outcome]) => outcome === "malformed"),
         ).toBe(true);
      }
   });

   it("fails storage= on a view and a named query, with the #(extract) line in its place", async () => {
      const c = await compiled(`${RAW}source: t is raw extend {
  #@ persist storage="lake"
  view: v is { group_by: c }
}
#@ persist { storage="lake" }
query: q is raw -> { group_by: c }
`);
      const got = retired(c);
      expect(got.map(([subject]) => subject).sort()).toEqual(["q", "t -> v"]);
      for (const [, outcome, rewrite] of got) {
         expect(outcome).toBe("malformed");
         expect(String(rewrite)).toContain(
            'write `#(extract) into="<connection>.<table>"` in place of the `#@ persist` line',
         );
      }
   });

   it("fails the load of a package whose view or named query writes #@ persist storage=", async () => {
      for (const text of [
         `source: t is duckdb.sql("select 1 as id, 'a' as c") extend {\n  #@ persist storage="lake"\n  view: v is { group_by: c }\n}\n`,
         `source: t is duckdb.sql("select 1 as id, 'a' as c")\n#@ persist storage="lake"\nquery: q is t -> { group_by: c }\n`,
      ]) {
         const root = await fs.mkdtemp(
            path.join(os.tmpdir(), "persist-storage-"),
         );
         try {
            const envPath = path.join(root, "env");
            await fs.mkdir(envPath, { recursive: true });
            const env = await Environment.create("e", envPath, []);
            const loaded = await env
               .installPackage("pkg", async (staging) =>
                  writePackageFiles(staging, { "m.malloy": text }),
               )
               .then(
                  () => "loaded",
                  (e: unknown) => String((e as Error).message),
               );
            expect([text, loaded]).toEqual([
               text,
               expect.stringContaining("[persist-retired-key]"),
            ]);
            await env.closeAllConnections().catch(() => undefined);
         } finally {
            await fs.rm(root, { recursive: true, force: true });
         }
      }
   });

   it("fails the load on a bare #@ persist on a source, a view and a named query", async () => {
      const c = await compiled(`${RAW}#@ persist
source: s is raw -> { group_by: id, c }
source: t is raw extend {
  #@ persist
  view: v is { group_by: c }
}
#@ persist
query: q is raw -> { group_by: c }
`);
      expect(retired(c)).toEqual([]);
      const refused = (c.annotationFindings ?? [])
         .filter((f) => f.code === "persist-retired")
         .map((f) => [f.subject, f.outcome, f.model, f.message, f.rewrite]);
      const rewrite =
         "write `#(materialize)` in place of the `#@ persist` line (`#@ -persist` stays valid)";
      expect(refused.sort()).toEqual([
         [
            "q",
            "malformed",
            "m.malloy",
            '#@ persist query "q": `#@ persist` on a named query is no longer read: write `#(materialize)`',
            rewrite,
         ],
         [
            "s",
            "malformed",
            "m.malloy",
            '#@ persist source "s": `#@ persist` on a source is no longer read: write `#(materialize)`',
            `${rewrite}. A query-shaped source then rebuilds once: the same table name and answers, under a new entity id, and a source whose own \`where:\` reads no given stores only the rows it admits (docs/materialization-migration.md)`,
         ],
         [
            "t -> v",
            "malformed",
            "m.malloy",
            '#@ persist view "t -> v": `#@ persist` on a view is no longer read: write `#(materialize)`',
            rewrite,
         ],
      ]);
   });

   it("points each refusal at its #@ persist line", async () => {
      const text = `${RAW}#@ persist name="k"
source: keyed is raw -> { group_by: id, c }
#@ persist
source: base is raw -> { group_by: id, c }
source: t is raw extend {
  #@ persist
  view: v is { group_by: c }
}
#@ persist
query: q is raw -> { group_by: c }
`;
      const c = await compiled(text);
      const lines = text.split("\n");
      // The 0-based line of the `#@ persist` note just above `declaring`.
      const lineAbove = (declaring: string) =>
         lines.findIndex((l) => l.trimStart().startsWith(declaring)) - 1;
      const at = (c.annotationFindings ?? [])
         .filter((f) => f.code.startsWith("persist-retired"))
         .map((f) => [f.subject, f.code, f.at?.range.start.line])
         .sort();
      expect(at).toEqual([
         ["base", "persist-retired", lineAbove("source: base")],
         ["keyed", "persist-retired", lineAbove("source: keyed")],
         ["q", "persist-retired", lineAbove("query: q")],
         ["t -> v", "persist-retired", lineAbove("view: v")],
      ]);
      for (const [, , line] of at)
         expect(lines[line as number]).toContain("#@ persist");
   });

   it("reports a keyed source line once, as persist-retired, and never #@ -persist or an inherited #@ persist", async () => {
      const c = await compiled(`${RAW}#@ persist name="k"
source: keyed is raw -> { group_by: id, c }
#@ persist
source: base is raw -> { group_by: id, c }
source: child is base extend { where: id > 0 }
#@ -persist
source: off is base extend { where: id > 1 }
source: t is raw extend {
  #@ persist
  view: v is { group_by: c }
}
source: u is t extend {
  #@ -persist
  view: w is { group_by: c }
}
`);
      const codes = (c.annotationFindings ?? [])
         .filter((f) => f.code.startsWith("persist-retired"))
         .map((f) => [f.subject, f.code])
         .sort();
      expect(codes).toEqual([
         ["base", "persist-retired"],
         ["keyed", "persist-retired"],
         ["t -> v", "persist-retired"],
      ]);
   });

   it("never reads the #@ persist lines Publisher generates for #(materialize)", async () => {
      const c =
         await compiled(`${RAW}#(materialize) name="x" freshness.window="1d"
source: s is raw -> { group_by: id, c }
`);
      expect(c.annotationFindings ?? []).toEqual([]);
   });

   it("classifies a note by what it attaches to, past comments and other notes between", async () => {
      const c = await compiled(`${RAW}#@ persist name="a1"
// a comment between
source: a1 is raw -> { group_by: id, c }

#@ persist name="a2"
-- a dash comment
#(doc) a doc
source: a2 is raw -> { group_by: id, c }

#@ persist name="a3"
/* a block
   comment */
query: q3 is raw -> { group_by: c }

source: t is raw extend {
  #@ persist name="v1"
  #|(doc)
  a multi-line doc,
  source: not a statement
  |#
  view: v1 is { group_by: c }

  view:
    #@ persist name="v2"
    // comment
    v2 is { group_by: c }
    #@ persist name="v3"
    v3 is { group_by: id }
}

query:
  #@ persist name="q4"
  q4 is raw -> { group_by: id }
`);
      expect(
         (c.annotationFindings ?? [])
            .filter((f) =>
               ["persist-retired-key", "persist-retired"].includes(f.code),
            )
            .map((f) => [f.subject, f.code])
            .sort(),
      ).toEqual([
         ["a1", "persist-retired"],
         ["a2", "persist-retired"],
         ["q3", "persist-retired-key"],
         ["q4", "persist-retired-key"],
         ["t -> v1", "persist-retired-key"],
         ["t -> v2", "persist-retired-key"],
         ["t -> v3", "persist-retired-key"],
      ]);
   });

   // The rewrite is MOTLY an author pastes: each value must read back as the
   // type it was written as, a date as a date and a string with a quote in it
   // as that string.
   it("writes each value in the rewrite so it reads back as written", () => {
      const [finding] = persistKeysRetiredFindings(
         new Annotations({
            blockNotes: [
               {
                  text: '#@ persist name="say \\"hi\\"" query_metadata.since=@2024-01-01 query_metadata.n=3',
                  at: AT,
               },
            ],
         } as never),
         "view",
      );
      const line = /`(#\(materialize\)[^`]*)`/.exec(
         finding?.rewrite ?? "",
      )?.[1];
      expect(line).toBe(
         '#(materialize) name="say \\"hi\\"" query_metadata.since=@2024-01-01T00:00:00.000Z query_metadata.n=3',
      );
      const tag = parseAnnotation([
         `# ${line!.slice("#(materialize) ".length)}`,
      ]).tag;
      expect(tag.text("name")).toBe('say "hi"');
      expect(tag.date("query_metadata", "since")).toEqual(
         new Date("2024-01-01T00:00:00.000Z"),
      );
      expect(tag.numeric("query_metadata", "n")).toBe(3);
   });

   it("keeps a flag with no value in the rewrite", async () => {
      const c = await compiled(`${RAW}source: t is raw extend {
  #@ persist name="v" query_metadata
  view: v is { group_by: c }
}
`);
      const [[, , message]] = retired(c);
      expect(message).toContain(
         'write `#(materialize) name="v" query_metadata` in place of the `#@ persist` line',
      );
   });

   it("reports a keyed incremental line on a named query once, as persist-retired-key, and labels a query's findings as a query's", async () => {
      const c =
         await compiled(`${RAW}#@ persist refresh="incremental" watermark="id"
query: q is raw -> { group_by: id }
#(materialize) refresh="incremental" watermark="id"
query: q2 is raw -> { group_by: id }
`);
      expect(
         (c.annotationFindings ?? []).map((f) => [f.subject, f.code]).sort(),
      ).toEqual([
         ["q", "persist-retired-key"],
         ["q2", "materialize-query-invalid"],
      ]);
   });
});
