// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `#(doc)` is the one description (0.30.0, D2). Each older description form
 * names the exact `#(doc)` line to write. A given's `#(description="…")`,
 * `#(description) …` and `# description=` warn (`description-deprecated`) and
 * are still read when there is no `#(doc)`, for the versions published with
 * them: a new publish is refused. So it is with `#(markdown)` on a source, a
 * query or a given, which nothing reads (`markdown-misplaced`).
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   Annotations,
   FixedConnectionMap,
   InMemoryURLReader,
   Runtime,
} from "@malloydata/malloy";
import { afterAll, describe, expect, it, spyOn } from "bun:test";
import {
   annotationNearMisses,
   authoredNotes,
   givenNotes,
} from "./annotation_near_miss";
import { modelAnnotationFindings } from "./model_annotation_findings";
import { nearMissLogMessages } from "../compile/compile_source";
import {
   findingSeverity,
   PUBLISHER_ROUTES,
} from "../core/annotations/annotation_reader";
import {
   deprecatedDescriptionFinding,
   givenHelperText,
   givenNoteReader,
} from "../core/annotations/description_note";
import * as motly from "../core/annotations/motly";
import {
   malloyGivensToApi,
   readGivenControlSpec,
   type MalloyGiven,
} from "../governance/given";
import { testFileURL } from "../../test_helpers/test_file_url";

const duckdb = new DuckDBConnection("duckdb");
afterAll(async () => {
   await duckdb.close();
});

async function modelDefOf(text: string) {
   const runtime = new Runtime({
      urlReader: new InMemoryURLReader(
         new Map([[testFileURL("m.malloy"), text]]),
      ),
      connections: new FixedConnectionMap(
         new Map([["duckdb", duckdb]]),
         "duckdb",
      ),
   });
   return (await runtime.loadModel(new URL(testFileURL("m.malloy"))).getModel())
      ._modelDef;
}

/** A compiled model's findings, as its load makes them. */
const scan = (modelDef: Awaited<ReturnType<typeof modelDefOf>>) =>
   annotationNearMisses(authoredNotes(modelDef), {
      givens: givenNotes(modelDef),
   });

async function findings(text: string) {
   const modelDef = await modelDefOf(text);
   return scan(modelDef).map((f) => ({
      code: f.code,
      severity: findingSeverity(f),
      subject: f.subject,
      rewrite: f.rewrite,
   }));
}

const GIVENS = `##! experimental.givens\n`;
const RAW = `source: raw is duckdb.sql("SELECT 1 AS a, 2 AS b")`;
const given = (notes: string) =>
   `${GIVENS}given:\n${notes}\n  REGION :: string is 'x'\n${RAW}\n`;

describe("a given's helper text is its #(doc)", () => {
   it("loads a given described with #(doc), with no finding", async () => {
      expect(await findings(given("  #(doc) Region to focus on"))).toEqual([]);
   });

   it("reads #(doc) as the given's helper text", () => {
      expect(
         readGivenControlSpec([
            `#(doc) Region to focus on\n`,
            `# label="Region"\n`,
         ]),
      ).toEqual({ description: "Region to focus on", label: "Region" });
   });

   it("reads a #|(doc) block as the helper text, its lines kept", () => {
      expect(
         readGivenControlSpec([
            `#|(doc)\nRegion to focus on.\nLeave empty for all.\n`,
         ]),
      ).toEqual({ description: "Region to focus on.\nLeave empty for all." });
   });

   it("still reads # description=, #(description=…) and #(description) … when there is no #(doc)", () => {
      expect(readGivenControlSpec([`# description="Region"\n`])).toEqual({
         description: "Region",
      });
      expect(
         readGivenControlSpec([`#(description="Region to focus on")\n`]),
      ).toEqual({ description: "Region to focus on" });
      expect(
         readGivenControlSpec([`#(description) Region to focus on\n`]),
      ).toEqual({ description: "Region to focus on" });
   });

   it("prefers #(doc) over a deprecated spelling", () => {
      expect(
         readGivenControlSpec([
            `#(description="Old")\n`,
            `#(doc) Region to focus on\n`,
         ]),
      ).toEqual({ description: "Region to focus on" });
   });

   it("reads the last # description= of two, as 0.29 did", () => {
      expect(
         readGivenControlSpec([
            `# description="First"\n`,
            `# description="Last"\n`,
         ]),
      ).toEqual({ description: "Last" });
   });
});

describe("deprecated description forms on a given warn with the #(doc) rewrite", () => {
   it.each([
      [
         '#(description="…") with a value of several words',
         `  #(description="Region to focus on")`,
         "write `#(doc) Region to focus on` in its place",
      ],
      [
         '#(description="…") with a one-word value',
         `  #(description="Region")`,
         "write `#(doc) Region` in its place",
      ],
      [
         "#(description) followed by text",
         `  #(description) Region to focus on`,
         "write `#(doc) Region to focus on` in its place",
      ],
      [
         "# description= alone",
         `  # description="Region to focus on"`,
         "write `#(doc) Region to focus on` in its place",
      ],
      [
         "# description= beside other control keys",
         `  # label="Region" description="Region to focus on"`,
         "remove `description=` from the tag, and write `#(doc) Region to focus on` on its own line above the given",
      ],
   ])("%s", async (_name, notes, rewrite) => {
      expect(await findings(given(notes))).toEqual([
         {
            code: "description-deprecated",
            severity: "warn",
            subject: "REGION",
            rewrite,
         },
      ]);
   });

   it("warns on # description= whose value reads the environment, which is never parsed", async () => {
      expect(await findings(given(`  # description="@env.HELP"`))).toEqual([
         {
            code: "description-deprecated",
            severity: "warn",
            subject: "REGION",
            rewrite:
               "remove `description=`, and write `#(doc) <the helper text>` on its own line above the given",
         },
      ]);
   });

   it.each([
      [`  # description=""`, "remove the line"],
      [
         `  # label="Region" description=""`,
         "remove `description=` from the tag",
      ],
   ])("tells an empty %s to drop it", async (notes, rewrite) => {
      expect(await findings(given(notes))).toEqual([
         {
            code: "description-deprecated",
            severity: "warn",
            subject: "REGION",
            rewrite,
         },
      ]);
   });

   it("leaves # description= on a field alone: it is the renderer's tag there", async () => {
      expect(
         await findings(
            `${RAW} extend {\n  # description="tooltip"\n  dimension: c is a\n}\n`,
         ),
      ).toEqual([]);
   });
});

describe("#(markdown) is report prose on the model only", () => {
   it("loads a model-level ##(markdown) note and a ##|(markdown) block", async () => {
      expect(
         await findings(
            `##(markdown) Some prose\n##|(markdown) intro\nHello.\n|##\n${RAW}\n`,
         ),
      ).toEqual([]);
   });

   // It attached to a source, a query and a given until 0.30.0; a view and a
   // field it never did, and those keep the route's older code.
   it.each([
      [
         "on a source",
         `#(markdown) Rows from the raw table\n${RAW}\n`,
         "raw",
         "write `#(doc) Rows from the raw table`: `#(doc)` is the one description of what it sits on",
      ],
      [
         "on a query",
         `${RAW}\n#(markdown) Every row\nquery: q is raw -> { select: a }\n`,
         "q",
         "write `#(doc) Every row`: `#(doc)` is the one description of what it sits on",
      ],
      [
         "on a given",
         given(`  #(markdown) Region to focus on`),
         "REGION",
         "write `#(doc) Region to focus on`: `#(doc)` is the one description of what it sits on",
      ],
      [
         "as a block on a source",
         `#|(markdown)\nRows from the raw table\n|#\n${RAW}\n`,
         "raw",
         "write `#|(doc)` in place of `#|(markdown)`, its body kept: `#(doc)` is the one description of what it sits on",
      ],
      [
         "on a view",
         `${RAW} extend {\n  #(markdown) By a\n  view: v is { group_by: a }\n}\n`,
         "raw.v",
         "write `#(doc) By a`: `#(doc)` is the one description of what it sits on",
      ],
      [
         "on a dimension",
         `${RAW} extend {\n  #(markdown) The a column\n  dimension: c is a\n}\n`,
         "raw.c",
         "write `#(doc) The a column`: `#(doc)` is the one description of what it sits on",
      ],
   ])("reports %s", async (name, text, subject, rewrite) => {
      const never = ["on a view", "on a dimension"].includes(name);
      expect(await findings(text)).toEqual([
         {
            code: never ? "markdown-invalid" : "markdown-misplaced",
            severity: never ? "error" : "warn",
            subject,
            rewrite,
         },
      ]);
   });

   it("refuses a detached placement once the registry stops warning on it", async () => {
      const markdown = PUBLISHER_ROUTES.markdown as {
         detachedEnforcement?: "warn" | "fail";
      };
      const was = markdown.detachedEnforcement;
      markdown.detachedEnforcement = "fail";
      try {
         const [finding] = await findings(`#(markdown) Orders\n${RAW}\n`);
         expect(finding).toMatchObject({
            code: "markdown-misplaced",
            severity: "error",
         });
      } finally {
         markdown.detachedEnforcement = was;
      }
   });

   it("does not read (b) in a one-line note's text as a block", async () => {
      expect(
         (await findings(`#(markdown) see a|(b) thing\n${RAW}\n`))[0]?.rewrite,
      ).toStartWith("write `#(doc) see a|(b) thing`:");
   });

   it("says before each field, where one #(markdown) sits over two", async () => {
      const [finding] = await findings(
         `${RAW} extend {\n  #(markdown) Both\n  dimension: c is a, d is b\n}\n`,
      );
      expect(finding?.rewrite).toStartWith(
         "write `#(doc) Both` before each field:",
      );
   });
});

describe("a rewrite is a line that loads", () => {
   const LONG =
      "Net revenue after refunds, discounts and tax, in US dollars, counted on the day the order shipped and not the day it was placed";
   it.each([
      [`#(docs) ${LONG}`, `#(doc) ${LONG}`],
      [`#(doc "${LONG}")`, `#(doc) ${LONG}`],
      [`# (doc) ${LONG}`, `#(doc) ${LONG}`],
      ["#(markdwon) Orders", "#(doc) Orders"],
      ["#(Markdown) Orders", "#(doc) Orders"],
      ["# markdown Orders", "#(doc) Orders"],
      ["# text Orders", "#(doc) Orders"],
   ])("on a source, %s", async (note, line) => {
      const [finding] = await findings(`${note}\n${RAW}\n`);
      expect(finding?.rewrite).toBe(`write \`${line}\``);
      expect(await findings(`${line}\n${RAW}\n`)).toEqual([]);
   });

   it.each([
      [`  # description="Old"`, "remove the line"],
      [
         `  # label="Region" description="Old"`,
         "remove `description=` from the tag",
      ],
      [`  #(description="Old")`, "remove it"],
   ])("on a given with a #(doc), %s is only removed", async (note, rewrite) => {
      expect(
         (await findings(given(`  #(doc) Region\n${note}`))).map(
            (f) => f.rewrite,
         ),
      ).toEqual([`${rewrite}: the given's \`#(doc)\` already describes it`]);
   });

   it("shows the text inside the brackets of #(description), and reads none", () => {
      const adviceFor = (text: string) => {
         expect(givenHelperText([text], givenNoteReader())).toBeUndefined();
         return deprecatedDescriptionFinding({ text })?.rewrite;
      };
      for (const inside of [
         '"Region to show"',
         "'Region to show' ",
         "Region to show ",
      ]) {
         expect(adviceFor(`#(description ${inside})`)).toBe(
            "write `#(doc) Region to show` in its place",
         );
      }
      // A long run of spaces is read in one pass.
      const spaces = " ".repeat(50_000);
      const started = performance.now();
      for (const inside of [`${spaces}x"`, `"${spaces}`, `x${spaces}"`]) {
         expect(adviceFor(`#(description ${inside}`)).toBe(
            "write `#(doc) <the helper text>` in its place",
         );
      }
      expect(performance.now() - started).toBeLessThan(5_000);
   });

   it("names the text of the other #(description…) shapes", async () => {
      for (const note of [
         '#(description: "Region")',
         "#(description=Region)",
      ]) {
         expect((await findings(given(`  ${note}`)))[0]?.rewrite).toBe(
            "write `#(doc) Region` in its place",
         );
      }
   });
});

describe("each given keeps exactly the text it shows, whatever is applied first", () => {
   /** The helper text each given shows today. */
   async function shown(text: string) {
      const { givens } = await modelDefOf(text);
      return Object.fromEntries(
         Object.values(givens ?? {}).map((g) => [
            g.name,
            readGivenControlSpec(new Annotations(g.annotations).texts())
               .description,
         ]),
      );
   }

   /** `text` with one finding's rewrite done as it says. */
   function applied(text: string, line: number, rewrite: string): string {
      const lines = text.split("\n");
      const doc = /`(#\(doc\) [^`]*)`/.exec(rewrite)?.[1];
      const above = /` above ([\w, ]+?) \(/.exec(rewrite)?.[1];
      if (rewrite.startsWith("no one line")) {
         for (const [, name] of above!.matchAll(/(\w+)/g)) {
            const at = lines.findIndex((l) => l.includes(`${name} ::`));
            lines.splice(at, 0, doc!);
         }
      } else if (rewrite.startsWith("remove `description=` from the tag")) {
         const kept = lines[line].replace(/ description="[^"]*"/, "");
         lines.splice(
            line,
            1,
            kept,
            ...(rewrite.includes("write") ? [doc!] : []),
         );
      } else if (rewrite.startsWith("write")) lines[line] = doc!;
      else if (rewrite.startsWith("remove")) lines.splice(line, 1);
      else throw new Error(rewrite);
      return lines.join("\n");
   }

   const A1 = "  A1 :: string is 'x'";
   const A2 = "  A2 :: string is 'x'";
   it.each([
      [
         "an #(description=) over two givens, one with a #(doc)",
         `#(description="Both")\ngiven:\n  #(doc) Mine\n${A1}\n${A2}`,
      ],
      [
         "a # description= over two givens, one with a #(doc)",
         `# description="Both"\ngiven:\n  #(doc) Mine\n${A1}\n${A2}`,
      ],
      [
         "a tag with other keys over two givens, the second with a #(doc)",
         `# label="L" description="Both"\ngiven:\n${A1}\n  #(doc) Mine\n${A2}`,
      ],
      [
         "a tag with other keys over two givens that both show it",
         `# label="L" description="Both"\ngiven:\n${A1}\n${A2}`,
      ],
      [
         "a #(doc) over two givens, one with an old tag",
         `#(doc) Both\ngiven:\n${A1}\n  # description="Old"\n${A2}`,
      ],
      [
         "a #(doc) and an old spelling over two givens",
         `#(doc) Both\n#(description="Old")\ngiven:\n${A1}\n${A2}`,
      ],
      [
         "an old spelling over two givens, one with its own old tag",
         `#(description="Both")\ngiven:\n${A1}\n  # description="Old"\n${A2}`,
      ],
      [
         "an old spelling over three givens, one with a #(doc) and one with a tag",
         `# description="Both"\ngiven:\n  #(doc) Mine\n${A1}\n  # description="Old"\n${A2}\n  A3 :: string is 'x'`,
      ],
      [
         "both old spellings on one given",
         `given:\n  #(description="A")\n  # description="B"\n${A1}`,
      ],
      [
         "both, the tag first",
         `given:\n  # description="B"\n  #(description) A\n${A1}`,
      ],
      [
         "two # description= lines",
         `given:\n  # description="A"\n  # label="L" description="B"\n${A1}`,
      ],
      [
         "two #(description=) lines that say the same",
         `given:\n  #(description="A")\n  #(description="A")\n${A1}`,
      ],
      [
         "two old spellings over two givens",
         `# description="A"\n# description="B"\ngiven:\n${A1}\n${A2}`,
      ],
   ])("%s", async (_name, notes) => {
      const start = `${GIVENS}${notes}\n${RAW}\n`;
      const today = await shown(start);
      for (const pick of [0, -1]) {
         let text = start;
         for (let step = 0; ; step++) {
            expect(await shown(text)).toEqual(today);
            const next = scan(await modelDefOf(text)).at(pick);
            if (!next) break;
            expect(step).toBeLessThan(8);
            text = applied(text, next.at!.range.start.line, next.rewrite!);
         }
         expect(text).not.toContain("description");
      }
      // All of the advice at once, from the bottom up.
      let text = start;
      for (const f of scan(await modelDefOf(start)).sort(
         (a, b) => b.at!.range.start.line - a.at!.range.start.line,
      )) {
         text = applied(text, f.at!.range.start.line, f.rewrite!);
      }
      expect(await shown(text)).toEqual(today);
   });

   it("names each given to describe, and does not say remove, where one line cannot keep every text", async () => {
      const [finding, ...rest] = await findings(
         `${GIVENS}#(description="Both")\ngiven:\n  #(doc) Mine\n${A1}\n${A2}\n${RAW}\n`,
      );
      expect(rest).toEqual([]);
      expect(finding.rewrite).toBe(
         "no one line keeps the text of every given this note is on, so write one `#(doc)` above each given that shows it, not above the `given:`: `#(doc) Both` above A2 (A1 already shows another text)",
      );
   });

   it("says which of two old spellings to keep the text of", async () => {
      expect(
         (
            await findings(given(`  #(description="A")\n  # description="B"`))
         ).map((f) => f.rewrite),
      ).toEqual([
         "remove it: the given's helper text is read from another note",
         "write `#(doc) B` in its place",
      ]);
   });
});

describe("a description beside a governance word does not hide its refusal", () => {
   it.each([
      "secure",
      "authorize",
      "access_filter",
      "classification",
      "carries",
   ])(
      '# %s description="…" on a given fails the load, as without the description',
      async (word) => {
         const refusals = async (note: string) =>
            [...nearMissLogMessages(await modelDefOf(given(`  ${note}`)))]
               .filter((m) => m.severity === "error")
               .map((m) => m.code);
         const bare = await refusals(`# ${word}`);
         expect(bare.length).toBeGreaterThan(0);
         for (const note of [
            `# ${word} description="Tenant id"`,
            `# description="Tenant id" ${word}`,
         ]) {
            const found = await findings(given(`  ${note}`));
            expect(found.map((f) => f.code)).toContain(
               "description-deprecated",
            );
         }
         expect(await refusals(`# ${word} description="Tenant id"`)).toEqual(
            bare,
         );
      },
   );
});

describe("a near miss before a statement that declares two fields", () => {
   it.each([
      ["#(markdwon) By a", "write `#(doc) By a` before each field"],
      ["#(docs) By a", "write `#(doc) By a` before each field"],
      ["#(text) By a", "write `#(doc) By a` before each field"],
      ["# doc By a", "write `#(doc) By a` before each field"],
   ])("%s is written before each field", async (note, rewrite) => {
      const [finding] = await findings(
         `${RAW} extend {\n  ${note}\n  dimension: c is a, d is b\n}\n`,
      );
      expect(finding?.rewrite).toBe(rewrite);
   });
});

describe("a note above a statement that declares many givens", () => {
   const NOTES = 12;
   const compiled = (givens: number) => {
      const notes = Array.from(
         { length: NOTES },
         (_, i) => `# description="Text ${i}"\n`,
      ).join("");
      const names = Array.from(
         { length: givens },
         (_, i) => `  G${i} :: string is 'x'\n`,
      ).join("");
      return modelDefOf(`${GIVENS}${notes}given:\n${names}${RAW}\n`);
   };
   const parses = (run: () => void): number => {
      const spy = spyOn(motly, "parseBounded");
      try {
         run();
         return spy.mock.calls.length;
      } finally {
         spy.mockRestore();
      }
   };

   it("is parsed no more often for forty givens than for one", async () => {
      const [one, forty] = [await compiled(1), await compiled(40)];
      const once = parses(() => void scan(one));
      expect(once).toBeGreaterThanOrEqual(NOTES);
      expect(parses(() => void scan(forty))).toBe(once);
   });

   it("is not parsed to list the notes, or for findings already cached", async () => {
      const forty = await compiled(40);
      expect(parses(() => void authoredNotes(forty))).toBe(0);
      modelAnnotationFindings(forty);
      const again = await compiled(40);
      expect(parses(() => void modelAnnotationFindings(again))).toBe(0);
   });

   it("is judged again when only the givens under it change", async () => {
      const advice = async (givens: string) =>
         modelAnnotationFindings(
            await modelDefOf(
               `${GIVENS}# label="L" description="D"\ngiven:\n  A :: string is 'x'\n${givens}${RAW}\n`,
            ),
         ).map((f) => f.rewrite);
      expect((await advice(""))[0]).toEndWith("above the given");
      expect((await advice("  B :: string is 'x'\n"))[0]).toEndWith(
         "above the `given:`",
      );
   });

   it("is parsed once for the whole given surface", async () => {
      const givens = Object.values((await compiled(40)).givens ?? {}).map(
         (given) => ({
            name: given.name,
            type: given.type,
            annotations: new Annotations(given.annotations),
         }),
      ) as unknown as MalloyGiven[];
      let api: ReturnType<typeof malloyGivensToApi> = [];
      // Each note once, and each given's `#` lines once, as one tag.
      expect(parses(() => (api = malloyGivensToApi(givens)))).toBe(
         NOTES + givens.length,
      );
      expect(api).toHaveLength(40);
      expect(new Set(api.map((given) => given.description))).toEqual(
         new Set([`Text ${NOTES - 1}`]),
      );
   });
});

describe("a long run of backslashes after an open quote is read at once", () => {
   // Thirty-four took 100 ms, and 2.6 times more with every two more, when a
   // backslash matched both branches of the quoted text. Node never gives up
   // on it (Bun does, past about 36), so the short run is what is timed.
   it.each([
      ["#(description=…)", '#(description="', ""],
      ["#(description) …", '#(description) "', " x"],
      ["a near miss of #(doc)", '#(docs) "', " x"],
   ])("%s", (_name, open, close) => {
      for (const n of [34, 4000]) {
         const text = open + "\\".repeat(n) + close;
         const runs = [1, 2, 3].map(() => {
            const started = performance.now();
            readGivenControlSpec([text]);
            annotationNearMisses([
               { text, placement: "given", subject: "REGION" },
            ]);
            return performance.now() - started;
         });
         expect(Math.min(...runs)).toBeLessThan(50);
      }
   });
});
