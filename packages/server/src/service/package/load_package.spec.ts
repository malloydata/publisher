// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";

const SRC = path.resolve(__dirname, "../..");
/** `getModel` with an argument on a package; `Model.getModel` and the controller's differ. */
const READS_A_MODEL =
   /(?<!Controller|\bmodel|\bwritten)\s*\.getModel\(\s*[^)\s]/;

describe("withModel", () => {
   it("is the only way that the server's code reads a package's model", () => {
      const readers = fs
         .readdirSync(SRC, { recursive: true, encoding: "utf8" })
         .map((file) => file.split(path.sep).join("/"))
         .filter(
            (file) =>
               file.endsWith(".ts") &&
               !file.endsWith(".spec.ts") &&
               !file.startsWith("test_helpers/") &&
               READS_A_MODEL.test(
                  fs.readFileSync(path.join(SRC, file), "utf8"),
               ),
         );
      // A model read any other way could leave memory while it is in use.
      expect(readers.sort()).toEqual([
         "service/package/load_package.ts",
         "service/package/package.ts",
      ]);
   });
});
