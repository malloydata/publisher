// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { MalloyError, Runtime } from "@malloydata/malloy";
import { afterAll, describe, expect, it } from "bun:test";
import { testFileURL } from "../../test_helpers/test_file_url";
import {
   problemInText,
   problemsInText,
   textAt,
   textOffset,
   textSpan,
   type TextRange,
} from "./text_span";

const conn = new DuckDBConnection("duckdb", ":memory:");
afterAll(() => conn.close());

const EMOJI = "\u{1F4C8}";
const MODEL_URL = testFileURL("pkg", "m.malloy");

const load = (text: string) =>
   new Runtime({
      connection: conn,
      urlReader: { readURL: async () => text },
   })
      .loadModel(new URL(MODEL_URL))
      .getModel();

const range = (sl: number, sc: number, el: number, ec: number): TextRange => ({
   start: { line: sl, character: sc },
   end: { line: el, character: ec },
});

describe("textSpan, on the ranges Malloy compiles", () => {
   const DECLARATIONS = {
      base_t: `base_t is duckdb.sql("select 1 as id") extend {
  dimension: twice is id * 2
}`,
      two: `two is base_t extend { dimension: mark is '${EMOJI}é' }`,
      three: "three is base_t",
   };
   const VIEW = "v is { group_by: id }";
   const model = (head: string, inline: string) =>
      `${head}source: ${DECLARATIONS.base_t}
${inline} source: ${DECLARATIONS.two}
source: ${DECLARATIONS.three}
source: four is base_t extend {
  ${inline} view: ${VIEW}
}
`;
   for (const [label, text] of Object.entries({
      "no emoji before it": model("", ""),
      "an emoji before it": model(`// ${EMOJI}\n`, ""),
      "several before it, more than its line is wide": model(
         `// ${EMOJI.repeat(12)}\n`,
         "",
      ),
      "one on its line": model("", `/* ${EMOJI} */`),
      "one before it and one on its line": model(
         `// é ${EMOJI}\n`,
         `/* ${EMOJI}é */`,
      ),
      "Windows line ends": model(`// ${EMOJI}\n`, `/* ${EMOJI} */`).replace(
         /\n/g,
         "\r\n",
      ),
   })) {
      it(`reads each declaration whole with ${label}`, async () => {
         const { contents } = (await load(text))._modelDef;
         for (const [name, written] of Object.entries(DECLARATIONS)) {
            const { location } = contents[name] as {
               location: { range: TextRange };
            };
            expect(textAt(text, location.range)?.replace(/\r/g, "")).toBe(
               written,
            );
         }
         const four = contents.four as {
            fields: {
               as?: string;
               name: string;
               location: { range: TextRange };
            }[];
         };
         const view = four.fields.find((f) => (f.as ?? f.name) === "v");
         expect(view && textAt(text, view.location.range)).toBe(VIEW);
      });
   }

   it("reads nothing where Malloy could not place the end", async () => {
      const text = model(`// ${EMOJI.repeat(90)}\n`, "");
      const { contents } = (await load(text))._modelDef;
      const { location } = contents.three as { location: { range: TextRange } };
      expect(textSpan(text, location.range)).toBeUndefined();
   });
});

describe("textSpan", () => {
   it("spans lines, the last one's end included", () => {
      expect(textAt("alpha\nbravo\ncharlie", range(0, 1, 2, 7))).toBe(
         "lpha\nbravo\ncharlie",
      );
   });

   it("is undefined for a range that does not fit the text", () => {
      for (const r of [
         range(0, 0, 9, 0),
         range(9, 0, 9, 1),
         range(0, 9, 1, 1),
         range(0, 0, 0, 9),
         range(1, 3, 1, 1),
         range(-1, 0, 0, 1),
      ]) {
         expect(textSpan("alpha\nbravo", r)).toBeUndefined();
      }
   });
});

describe("textOffset", () => {
   it("counts an emoji on the line as one", () => {
      const text = `a\n${EMOJI}é${EMOJI}b`;
      expect(textOffset(text, { line: 1, character: 3 })).toBe(
         text.indexOf("b"),
      );
      expect(textOffset(text, { line: 1, character: 4 })).toBe(text.length);
      expect(textOffset(text, { line: 1, character: 5 })).toBeUndefined();
      expect(
         textOffset(`${EMOJI}\nb`, { line: 0, character: 2 }),
      ).toBeUndefined();
   });
});

describe("a problem's columns", () => {
   it("are a string's, in the text of the file each names", async () => {
      const text = `// ${EMOJI}\nsource: base_t is duckdb.sql("select 1 as id")
/* ${EMOJI} */ source: bad is base_t extend { dimension: q is nosuch + 1 }
`;
      const error = await load(text).then(
         () => undefined,
         (e: unknown) => e as MalloyError,
      );
      const [problem] = await problemsInText(
         error?.problems ?? [],
         async (url) => (url === MODEL_URL ? text : undefined),
      );
      const at = text.split("\n")[2].indexOf("nosuch");
      expect(problem.at?.range).toEqual(range(2, at, 2, at + "nosuch".length));
   });

   it("are left as they are with no emoji, no text or no place", async () => {
      const problem = { at: { url: MODEL_URL, range: range(0, 1, 0, 2) } };
      expect(problemInText("source: é")(problem)).toBe(problem);
      expect(
         await problemsInText([problem, {}], async () => undefined),
      ).toEqual([problem, {}]);
   });

   it("keep a place a place", () => {
      const at = { url: MODEL_URL, range: range(1, 0, 1, 0) };
      expect(problemInText(`// ${EMOJI}\nb`)({ at })).toEqual({ at });
   });
});
