// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, describe, expect, it } from "bun:test";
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
});
