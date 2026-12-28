// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, describe, expect, it, spyOn } from "bun:test";
import * as malloy from "@malloydata/malloy";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { storedTextKey } from "../address/stored_address";
import { storedDeclarationTexts } from "./extract_scan";

const dirs: string[] = [];
afterAll(() => {
   for (const d of dirs) fs.rmSync(d, { recursive: true, force: true });
});

function packageOf(files: Record<string, string>): string {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "stored-texts-"));
   dirs.push(dir);
   for (const [file, text] of Object.entries(files)) {
      fs.writeFileSync(path.join(dir, file), text);
   }
   return dir;
}

describe("storedDeclarationTexts", () => {
   it("names a given declared anywhere in the import closure by its declaration", async () => {
      const dir = packageOf({
         "a.malloy": "##! experimental.givens\ngiven: K :: number is 2\n",
         "b.malloy": "import \"a.malloy\"\nsource: base is duckdb.table('t')\n",
         "c.malloy":
            '##! experimental.givens\nimport "b.malloy"\nsource: stored is base extend { dimension: k is $K }\n',
      });
      const texts = await storedDeclarationTexts({ packagePath: dir });
      expect(texts.get(storedTextKey("c.malloy", "stored"))?.givens).toEqual([
         "K :: number is 2",
      ]);
   });

   it("names each source and given that no file it imports declares or exports", async () => {
      const unresolved = async (files: Record<string, string>) => {
         const texts = await storedDeclarationTexts({
            packagePath: packageOf(files),
         });
         return texts.get(storedTextKey("m.malloy", "stored"))?.unresolved;
      };
      const stored =
         '##! experimental.givens\nimport "b.malloy"\nsource: stored is raw extend { where: id > $LEAST }\n';
      const raw = "source: raw is duckdb.table('t')\n";
      const given = "##! experimental.givens\ngiven: LEAST :: number is 0\n";
      expect(await unresolved({ "m.malloy": stored })).toEqual([
         "$LEAST",
         "raw",
      ]);
      expect(
         await unresolved({ "m.malloy": stored, "b.malloy": given }),
      ).toEqual(["raw"]);
      expect(await unresolved({ "m.malloy": stored, "b.malloy": raw })).toEqual(
         ["$LEAST"],
      );
      expect(
         await unresolved({
            "m.malloy": stored,
            "b.malloy": `${given}${raw}export { LEAST }\n`,
         }),
      ).toEqual(["raw"]);
      expect(
         await unresolved({ "m.malloy": stored, "b.malloy": given + raw }),
      ).toEqual([]);
   });

   it("says what each name stands for only where one given is not all it reads renamed", async () => {
      const links = async (where: string) => {
         const texts = await storedDeclarationTexts({
            packagePath: packageOf({
               "g.malloy":
                  "##! experimental.givens\ngiven: a :: number is 0\ngiven: b :: number is 1\n",
               "m.malloy": `##! experimental.givens\nimport { x is a, y is b } from "g.malloy"\nsource: stored is duckdb.table('t') extend { where: ${where} }\n`,
            }),
         });
         return texts.get(storedTextKey("m.malloy", "stored"))?.links;
      };
      expect(await links("id > $x")).toBeUndefined();
      expect(await links("id > $x and id < $y")).toBeDefined();
   });

   it("takes the nearest declaration of a given", async () => {
      const dir = packageOf({
         "a.malloy": "##! experimental.givens\ngiven: K :: number is 2\n",
         "b.malloy":
            '##! experimental.givens\nimport "a.malloy"\ngiven: K :: number is 3\n',
         "c.malloy":
            "##! experimental.givens\nimport \"b.malloy\"\nsource: stored is duckdb.table('t') extend { dimension: k is $K }\n",
      });
      const texts = await storedDeclarationTexts({ packagePath: dir });
      expect(texts.get(storedTextKey("c.malloy", "stored"))?.givens).toEqual([
         "K :: number is 3",
      ]);
   });

   it("parses a file when a definition that needs it is asked for, and once", async () => {
      const dir = packageOf({
         "base.malloy": "source: base is duckdb.table('t')\n",
         "stored.malloy":
            'import "base.malloy"\nsource: stored is base extend { dimension: k is 1 }\n',
         "other.malloy":
            "source: other is duckdb.table('o') extend {\n  view: v is { group_by: x }\n}\n",
      });
      const Translator = malloy.MalloyTranslator;
      const parses = spyOn(malloy, "MalloyTranslator").mockImplementation(
         ((...args: ConstructorParameters<typeof Translator>) =>
            new Translator(...args)) as never,
      );
      const parsed = () =>
         (parses.mock.calls as unknown as [url: string][])
            .map(([url]) => path.basename(url))
            .sort();
      try {
         const texts = await storedDeclarationTexts({ packagePath: dir });
         expect(parsed()).toEqual([]);
         const stored = texts.get(storedTextKey("stored.malloy", "stored"));
         expect(stored?.ancestors.map((a) => a.name)).toEqual(["base"]);
         expect(parsed()).toEqual(["base.malloy", "stored.malloy"]);
         // The keys name every definition, so they parse the rest.
         expect([...texts.keys()].sort()).toEqual([
            storedTextKey("base.malloy", "base"),
            storedTextKey("other.malloy", "other"),
            storedTextKey("other.malloy", "other.v"),
            storedTextKey("stored.malloy", "stored"),
         ]);
         expect(parsed()).toEqual([
            "base.malloy",
            "other.malloy",
            "stored.malloy",
         ]);
         parses.mockClear();
         // Named ahead: parsed with its imports before the first answer.
         await storedDeclarationTexts({
            packagePath: dir,
            models: ["stored.malloy"],
         });
         expect(parsed()).toEqual(["base.malloy", "stored.malloy"]);
      } finally {
         parses.mockRestore();
      }
   });

   it("leaves a definition out of its own ancestry, whichever is asked for first", async () => {
      // Each names the other (a field shares a source's name), so what one
      // walk read must not answer the other's.
      const dir = packageOf({
         "m.malloy":
            "source: a is duckdb.table('t') extend { dimension: b is 1 }\n" +
            "source: b is duckdb.table('u') extend { dimension: a is 1 }\n",
      });
      const [a, b] = ["a", "b"].map((name) => storedTextKey("m.malloy", name));
      for (const order of [
         [a, b],
         [b, a],
      ]) {
         const texts = await storedDeclarationTexts({ packagePath: dir });
         for (const key of order) texts.get(key);
         expect(texts.get(a)?.ancestors.map((x) => x.name)).toEqual(["b"]);
         expect(texts.get(b)?.ancestors.map((x) => x.name)).toEqual(["a"]);
      }
   });
});
