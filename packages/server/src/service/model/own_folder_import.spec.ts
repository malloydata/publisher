// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import * as path from "path";
import { pathToFileURL } from "url";
import { compileURL } from "../core/compile_root";
import { ownFolderImportWarnings } from "./own_folder_import";

const folder = path.resolve("/srv/data/env/pkg/1.0.0");
/** A file's URL as Malloy names an import: decoded. */
const own = (file: string) =>
   decodeURI(pathToFileURL(path.join(folder, file)).href);
const plain = (file: string) => decodeURI(compileURL(file).href);

describe("ownFolderImportWarnings", () => {
   it("names each such import once, with the path to write", () => {
      const back = decodeURI(
         new URL("../1.0.0/shared/a b.malloy", compileURL("x.malloy")).href,
      );
      const helper = { [own("shared/base.malloy")]: {} };
      const warnings = ownFolderImportWarnings(
         [
            ["sub/m.malloy", { dependencies: { [back]: {} } }],
            // Through a file that is no model of its own, from two models.
            [
               "n.malloy",
               { dependencies: { [plain(".lib/h.malloy")]: helper } },
            ],
            [
               "o.malloy",
               { dependencies: { [plain(".lib/h.malloy")]: helper } },
            ],
         ],
         folder,
      );
      expect(
         warnings.map((w) => [
            w.model,
            w.code,
            w.severity,
            w.message.split(" Write ")[1],
         ]),
      ).toEqual([
         [
            "sub/m.malloy",
            "import-by-own-folder",
            "warn",
            'import "../shared/a b.malloy"',
         ],
         [
            ".lib/h.malloy",
            "import-by-own-folder",
            "warn",
            'import "../shared/base.malloy"',
         ],
      ]);
   });

   it("says nothing of a plain import, of another file, or of a model that did not compile", () => {
      expect(
         ownFolderImportWarnings(
            [
               ["m.malloy", { dependencies: { [plain("base.malloy")]: {} } }],
               [
                  "n.malloy",
                  { dependencies: { "https://x.test/a.malloy": {} } },
               ],
               ["o.malloy", undefined],
               ["p.malloynb", {}],
            ],
            folder,
         ),
      ).toEqual([]);
   });
});
